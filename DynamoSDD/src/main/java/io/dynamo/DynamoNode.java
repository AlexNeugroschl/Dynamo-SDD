package io.dynamo;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URLDecoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/** Symmetric HTTP node with independent network, coordination, replica and maintenance stages. */
public final class DynamoNode implements AutoCloseable {
    private static final int EXTERNAL_BODY_LIMIT = 2 * 1024 * 1024;
    private static final int INTERNAL_BODY_LIMIT = 16 * 1024 * 1024;
    private final NodeConfig config;
    private final Metrics metrics;
    private final Store store;
    private final PeerClient peers;
    private final ClusterService cluster;
    private final BackgroundService background;
    private final QuorumCoordinator coordinator;
    private final HttpServer server;
    private final ThreadPoolExecutor ingress;
    private final ThreadPoolExecutor coordination;
    private final ThreadPoolExecutor storageWorkers;
    private final ThreadPoolExecutor maintenance;
    private final ScheduledExecutorService scheduler;
    // Flush fsyncs must never delay quorum deadline or read-repair timers on the shared scheduler.
    private final ScheduledExecutorService flusher;
    private final HttpClient forwardingClient;
    private final AtomicBoolean closed = new AtomicBoolean();
    private final AtomicBoolean maintenanceActive = new AtomicBoolean();
    private final CountDownLatch terminated = new CountDownLatch(1);
    private volatile boolean started;

    public DynamoNode(NodeConfig config) throws IOException {
        this.config = config;
        metrics = new Metrics(config.id(), config.metricsPort());
        Store opened;
        try { opened = new RocksStore(config.dataDir(), config.partitions(), metrics); }
        catch (IOException | RuntimeException | Error e) { metrics.close(); throw e; }
        store = opened;
        ingress = pool("ingress", 4, 128); coordination = pool("coordination", 8, 128);
        storageWorkers = pool("storage", 4, 256); maintenance = pool("maintenance", 2, 32);
        scheduler = Executors.newScheduledThreadPool(2, Thread.ofPlatform().daemon().name(config.id() + "-timer-", 0).factory());
        flusher = Executors.newSingleThreadScheduledExecutor(Thread.ofPlatform().daemon().name(config.id() + "-flush").factory());
        peers = new PeerClient(config, metrics);
        cluster = new ClusterService(config, store, peers, metrics);
        background = new BackgroundService(config, store, cluster, peers, metrics);
        coordinator = new QuorumCoordinator(config, cluster::ring, store, peers, metrics, storageWorkers, scheduler);
        forwardingClient = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofMillis(config.rpcTimeoutMs())).build();
        try {
            server = HttpServer.create();
            server.setExecutor(ingress); server.createContext("/", this::accept);
        } catch (IOException e) { close(); throw e; }
    }
    private ThreadPoolExecutor pool(String stage, int threads, int queue) {
        return new ThreadPoolExecutor(threads, threads, 0, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(queue), Thread.ofPlatform().daemon().name(config.id() + "-" + stage + "-", 0).factory(),
                new ThreadPoolExecutor.AbortPolicy());
    }
    public NodeConfig config() { return config; }
    public Metrics metrics() { return metrics; }
    public Store store() { return store; }
    public ClusterService cluster() { return cluster; }
    public BackgroundService background() { return background; }
    public synchronized void start() throws IOException {
        if (started || closed.get()) throw new IllegalStateException("node cannot be started");
        URI address = URI.create(config.url());
        server.bind(new InetSocketAddress(address.getHost(), address.getPort() < 0 ? 80 : address.getPort()), 128);
        started = true; server.start();
        flusher.scheduleWithFixedDelay(() -> {
            if (closed.get()) return;
            try { store.flush(); metrics.gauge("buffered", store.bufferedCount()); }
            catch (Exception e) { metrics.increment("background_errors"); }
        }, config.flushIntervalMs(), config.flushIntervalMs(), TimeUnit.MILLISECONDS);
        scheduleMaintenance(() -> { try { cluster.bootstrap(); } catch (IOException e) { metrics.increment("background_errors"); } });
        if (config.background()) {
            scheduler.scheduleAtFixedRate(() -> scheduleMaintenance(cluster::gossip), 1000, 1000, TimeUnit.MILLISECONDS);
            scheduler.scheduleWithFixedDelay(() -> {
                if (!maintenanceActive.compareAndSet(false, true)) return;
                scheduleMaintenance(() -> { try { background.tick(); } finally { maintenanceActive.set(false); } });
            }, 200, 200, TimeUnit.MILLISECONDS);
        }
    }
    private void scheduleMaintenance(Runnable task) {
        if (closed.get()) return;
        try { maintenance.execute(() -> { try { task.run(); } catch (Exception e) { metrics.increment("background_errors"); } }); }
        catch (RejectedExecutionException e) { maintenanceActive.set(false); metrics.increment("background_throttled"); }
    }
    private record Incoming(HttpExchange exchange, String path, String method, JsonNode body, long start, long deadline) { }
    private void accept(HttpExchange exchange) {
        long start = System.nanoTime();
        try {
            String path = exchange.getRequestURI().getPath(); String method = exchange.getRequestMethod();
            int timeout = config.requestTimeoutMs();
            String forwardedTimeout = exchange.getRequestHeaders().getFirst("X-Dynamo-Timeout-Ms");
            if (forwardedTimeout != null) timeout = Math.min(timeout, Math.max(1, Integer.parseInt(forwardedTimeout)));
            JsonNode body = Json.MAPPER.createObjectNode();
            if (method.equals("POST") || method.equals("PUT")) {
                int limit = path.startsWith("/internal/") ? INTERNAL_BODY_LIMIT : EXTERNAL_BODY_LIMIT;
                String length = exchange.getRequestHeaders().getFirst("Content-Length");
                if (length != null && Long.parseLong(length) > limit) throw new HttpError(413, "request body too large");
                byte[] bytes = exchange.getRequestBody().readNBytes(limit + 1);
                if (bytes.length > limit) throw new HttpError(413, "request body too large");
                body = bytes.length == 0 ? Json.MAPPER.createObjectNode() : Json.tree(bytes);
                if (body == null || !body.isObject()) throw new IllegalArgumentException("JSON object required");
            }
            var incoming = new Incoming(exchange, path, method, body, start, start + Duration.ofMillis(timeout).toNanos());
            ThreadPoolExecutor workers = path.equals("/internal/read") || path.equals("/internal/write") ? storageWorkers
                    : path.startsWith("/internal/") ? maintenance : coordination;
            workers.execute(() -> handle(incoming));
        } catch (RejectedExecutionException e) { respondError(exchange, 503, "node overloaded"); }
        catch (HttpError e) { respondError(exchange, e.status, e.getMessage()); }
        catch (IOException | IllegalArgumentException e) { respondError(exchange, 400, "invalid request: " + e.getMessage()); }
    }
    private void handle(Incoming in) {
        HttpExchange exchange = in.exchange(); String path = in.path(); String method = in.method();
        exchange.getResponseHeaders().set("X-Dynamo-Node", config.id());
        boolean kv = path.equals("/v1/kv"); int status = 500;
        Runnable afterResponse = () -> { };
        try {
            if (kv) metrics.increment("requests");
            if (System.nanoTime() >= in.deadline() && !path.startsWith("/internal/")) throw new HttpError(503, "request queue deadline exceeded");
            Object output;
            if (path.equals("/health")) { requireMethod(method, "GET"); output = Map.of("node", config.id(), "status", cluster.isMember() ? "running" : "joining"); }
            else if (path.equals("/") || path.equals("/app.js") || path.equals("/style.css")) {
                requireMethod(method, "GET"); serveStatic(exchange, path); status = 200; return;
            } else if (path.equals("/admin/settings")) {
                requireMethod(method, "GET"); output = Map.of("grafanaUrl", config.grafanaUrl());
            } else if (path.equals("/admin/cluster")) {
                requireMethod(method, "GET"); output = cluster.state();
            } else if (path.equals("/admin/shutdown")) {
                requireMethod(method, "POST"); output = Map.of("stopping", true);
                afterResponse = () -> Thread.ofPlatform().daemon().name(config.id() + "-shutdown").start(this::close);
            } else if (path.equals("/admin/join")) {
                requireMethod(method, "POST"); output = cluster.join(Json.MAPPER.treeToValue(in.body(), NodeAddress.class));
            } else if (path.equals("/admin/remove")) {
                requireMethod(method, "POST"); output = cluster.remove(requiredText(in.body(), "id"));
            } else if (kv) {
                if (!method.equals("GET") && !method.equals("PUT")) throw new HttpError(405, "use GET or PUT");
                if (!cluster.isMember()) throw new HttpError(503, "node is joining or has been removed");
                String key = method.equals("GET") ? queryKey(exchange) : requiredText(in.body(), "key"); validateKey(key);
                CausalContext context = method.equals("PUT") ? CausalContext.decode(optionalText(in.body(), "context")) : CausalContext.empty();
                byte[] value = method.equals("PUT") ? decodeValue(in.body()) : null;
                if (forwardIfNeeded(in, key, context)) { status = 200; return; }
                long coordinationStart = System.nanoTime();
                try {
                    if (method.equals("PUT")) output = Map.of("context", coordinator.put(key, value, context, in.deadline()));
                    else {
                        var result = coordinator.get(key, in.deadline()); afterResponse = result.afterResponse();
                        if (result.versions().isEmpty()) { status = 404; output = Map.of("error", "key not found", "context", result.context()); }
                        else output = Map.of("versions", result.versions(), "context", result.context());
                    }
                } finally { metrics.record("coordination", method.equals("PUT") ? "put" : "get", System.nanoTime() - coordinationStart); }
            } else if (path.equals("/internal/read")) {
                requireMethod(method, "POST"); String key = requiredText(in.body(), "key"); validateKey(key);
                long storageStart = System.nanoTime();
                try { output = Map.of("versions", store.read(cluster.ring().partition(key), key)); }
                finally { if (!in.body().path("background").asBoolean(false)) metrics.foregroundStorage(System.nanoTime() - storageStart); }
            } else if (path.equals("/internal/write")) {
                requireMethod(method, "POST"); String key = requiredText(in.body(), "key"); validateKey(key);
                var versions = Json.MAPPER.convertValue(in.body().path("versions"), new TypeReference<List<VersionedValue>>() { });
                if (versions == null || versions.isEmpty() || versions.size() > 1024) throw new IllegalArgumentException("versions are required");
                int partition = cluster.ring().partition(key); String hint = optionalText(in.body(), "hintTarget");
                long storageStart = System.nanoTime();
                try {
                    boolean durable = in.body().path("durable").asBoolean(false);
                    boolean maintenance = in.body().path("background").asBoolean(false);
                    if (hint == null && maintenance) store.writeBackground(partition, key, versions, durable);
                    else if (hint == null) store.write(partition, key, versions, durable);
                    else store.writeHint(hint, partition, key, versions, durable);
                    output = Map.of("accepted", true);
                } finally { if (!in.body().path("background").asBoolean(false)) metrics.foregroundStorage(System.nanoTime() - storageStart); }
            } else if (path.equals("/internal/gossip")) {
                requireMethod(method, "POST"); output = cluster.merge(in.body().path("events"));
            } else if (path.equals("/internal/merkle")) { requireMethod(method, "POST"); output = background.merkle(in.body()); }
            else if (path.equals("/internal/scan")) { requireMethod(method, "POST"); output = background.scan(in.body()); }
            else if (path.equals("/internal/offer")) { requireMethod(method, "POST"); output = background.offer(in.body()); }
            else if (path.equals("/internal/transfer")) { requireMethod(method, "POST"); output = background.transfer(in.body()); }
            else throw new HttpError(404, "endpoint not found");
            if (status == 500) status = 200; send(exchange, status, output);
        } catch (HttpError e) { status = e.status; respondError(exchange, status, e.getMessage()); }
        catch (IllegalArgumentException e) { status = 400; respondError(exchange, status, e.getMessage()); }
        catch (QuorumCoordinator.Unavailable e) { status = 503; respondError(exchange, status, e.getMessage()); }
        catch (Exception e) { status = 503; metrics.increment("request_errors"); respondError(exchange, status, "operation unavailable: " + e.getMessage()); }
        finally {
            if (kv) {
                metrics.increment(status == 200 || status == 404 ? "requests_succeeded" : "requests_failed");
                metrics.record("request", method.equals("PUT") ? "put" : "get", System.nanoTime() - in.start());
            }
            if (path.startsWith("/admin/") || kv) metrics.record("ui", method.toLowerCase(java.util.Locale.ROOT), System.nanoTime() - in.start());
            try { afterResponse.run(); } catch (RejectedExecutionException ignored) { }
        }
    }
    private boolean forwardIfNeeded(Incoming in, String key, CausalContext context) throws Exception {
        long routingStart = System.nanoTime();
        try {
            var preference = cluster.ring().preferenceList(key);
            var primaries = preference.subList(0, Math.min(config.n(), preference.size()));
            boolean owner = primaries.stream().anyMatch(n -> n.id().equals(config.id()));
            boolean forwarded = in.exchange().getRequestHeaders().containsKey("X-Dynamo-Forwarded");
            if (forwarded && owner) return false;
            var candidates = new ArrayList<NodeAddress>();
            if (context.coordinator() != null) primaries.stream().filter(n -> n.id().equals(context.coordinator())).findFirst().ifPresent(candidates::add);
            if (owner && (candidates.isEmpty() || candidates.get(0).id().equals(config.id()))) return false;
            for (var node : primaries) if (!candidates.contains(node)) candidates.add(node);
            for (NodeAddress target : candidates) {
                if (target.id().equals(config.id())) return false;
                if (!peers.isAvailable(target)) continue;
                long remaining = in.deadline() - System.nanoTime();
                if (remaining <= 0) break;
                var builder = HttpRequest.newBuilder(URI.create(target.url().replaceAll("/$", "") + in.exchange().getRequestURI()))
                        .timeout(Duration.ofNanos(Math.min(remaining, Duration.ofMillis(config.rpcTimeoutMs()).toNanos() + Duration.ofMillis(config.requestTimeoutMs()).toNanos())))
                        .header("X-Dynamo-Forwarded", "1").header("X-Dynamo-Timeout-Ms", Long.toString(Math.max(1, TimeUnit.NANOSECONDS.toMillis(remaining))));
                if (in.method().equals("GET")) builder.GET();
                else builder.header("Content-Type", "application/json").PUT(HttpRequest.BodyPublishers.ofByteArray(Json.bytes(in.body())));
                try {
                    var response = forwardingClient.send(builder.build(), HttpResponse.BodyHandlers.ofByteArray());
                    if (response.statusCode() == 503) continue;
                    response.headers().firstValue("X-Dynamo-Node").ifPresent(v -> in.exchange().getResponseHeaders().set("X-Dynamo-Node", v));
                    sendBytes(in.exchange(), response.statusCode(), response.body(), "application/json; charset=utf-8"); return true;
                } catch (IOException e) { metrics.increment("forwarding_failures"); }
            }
            if (owner) return false;
            // All nominal coordinators are down: a clockwise substitute may coordinate sloppy replicas.
            if (!forwarded) return false;
            throw new HttpError(503, "no reachable coordinator");
        } finally { metrics.record("routing", in.method().equals("PUT") ? "put" : "get", System.nanoTime() - routingStart); }
    }
    private static String queryKey(HttpExchange exchange) {
        String query = exchange.getRequestURI().getRawQuery();
        if (query != null) for (String item : query.split("&")) {
            String[] pair = item.split("=", 2);
            if (URLDecoder.decode(pair[0], StandardCharsets.UTF_8).equals("key")) return pair.length == 1 ? "" : URLDecoder.decode(pair[1], StandardCharsets.UTF_8);
        }
        throw new IllegalArgumentException("key is required");
    }
    static void validateKey(String key) {
        if (key == null || key.isBlank() || key.getBytes(StandardCharsets.UTF_8).length > 8192) throw new IllegalArgumentException("key must be nonblank and <=8192 UTF-8 bytes");
    }
    static String requiredText(JsonNode body, String name) {
        if (!body.path(name).isTextual()) throw new IllegalArgumentException(name + " must be a string"); return body.path(name).asText();
    }
    static String optionalText(JsonNode body, String name) {
        if (!body.has(name) || body.path(name).isNull()) return null;
        return requiredText(body, name);
    }
    private static byte[] decodeValue(JsonNode body) {
        String encoded = requiredText(body, "value");
        if (encoded.length() > 1_398_104) throw new HttpError(413, "value must be under 1 MiB");
        byte[] value = Base64.getDecoder().decode(encoded);
        if (value.length >= 1_048_576) throw new HttpError(413, "value must be under 1 MiB"); return value;
    }
    private static void requireMethod(String actual, String expected) { if (!actual.equals(expected)) throw new HttpError(405, "use " + expected); }
    private static void serveStatic(HttpExchange exchange, String path) throws IOException {
        String resource = path.equals("/") ? "index.html" : path.substring(1);
        try (InputStream in = DynamoNode.class.getResourceAsStream("/web/" + resource)) {
            if (in == null) throw new HttpError(404, "resource not found");
            String type = resource.endsWith(".js") ? "text/javascript" : resource.endsWith(".css") ? "text/css" : "text/html";
            exchange.getResponseHeaders().set("Content-Security-Policy", "default-src 'self'; connect-src 'self'; style-src 'self'; script-src 'self'; base-uri 'none'; frame-ancestors 'none'");
            sendBytes(exchange, 200, in.readAllBytes(), type + "; charset=utf-8");
        }
    }
    private void send(HttpExchange exchange, int status, Object body) throws IOException {
        exchange.getResponseHeaders().set("X-Dynamo-Node", config.id()); sendBytes(exchange, status, Json.bytes(body), "application/json; charset=utf-8");
    }
    private static void sendBytes(HttpExchange exchange, int status, byte[] bytes, String contentType) throws IOException {
        exchange.getResponseHeaders().set("Content-Type", contentType); exchange.getResponseHeaders().set("Cache-Control", "no-store");
        exchange.sendResponseHeaders(status, bytes.length);
        try (var out = exchange.getResponseBody()) { out.write(bytes); } finally { exchange.close(); }
    }
    private static void respondError(HttpExchange exchange, int status, String message) {
        try { sendBytes(exchange, status, Json.bytes(Map.of("error", message == null ? "unavailable" : message)), "application/json; charset=utf-8"); }
        catch (IOException ignored) { exchange.close(); }
    }
    private static final class HttpError extends RuntimeException {
        final int status; HttpError(int status, String message) { super(message); this.status = status; }
    }
    @Override public void close() {
        if (!closed.compareAndSet(false, true)) return;
        scheduler.shutdownNow(); flusher.shutdown(); if (server != null) server.stop(0);
        try { if (!flusher.awaitTermination(3, TimeUnit.SECONDS)) flusher.shutdownNow(); }
        catch (InterruptedException e) { Thread.currentThread().interrupt(); flusher.shutdownNow(); }
        for (var executor : List.of(maintenance, coordination, storageWorkers, ingress)) executor.shutdown();
        for (var executor : List.of(maintenance, coordination, storageWorkers, ingress)) {
            try { if (!executor.awaitTermination(3, TimeUnit.SECONDS)) executor.shutdownNow(); }
            catch (InterruptedException e) { Thread.currentThread().interrupt(); executor.shutdownNow(); }
        }
        peers.close(); forwardingClient.close();
        try { store.close(); } catch (IOException e) { System.err.println("storage close failed: " + e.getMessage()); }
        metrics.close(); terminated.countDown();
    }
    /**
     * Abrupt stop for crash validation: no graceful drain, and the RAM write buffer is discarded
     * exactly as a process kill would lose it (operations already inside RocksDB complete first).
     */
    public void crash() {
        if (!closed.compareAndSet(false, true)) return;
        scheduler.shutdownNow(); flusher.shutdownNow(); if (server != null) server.stop(0);
        for (var executor : List.of(maintenance, coordination, storageWorkers, ingress)) executor.shutdownNow();
        peers.close(); forwardingClient.close();
        try { store.crash(); } catch (IOException e) { System.err.println("storage crash close failed: " + e.getMessage()); }
        metrics.close(); terminated.countDown();
    }
    public void awaitTermination() throws InterruptedException { terminated.await(); }
}
