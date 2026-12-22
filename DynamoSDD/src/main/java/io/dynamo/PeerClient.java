package io.dynamo;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/** Per-node transport and local-only failure observations. */
public final class PeerClient implements AutoCloseable {
    private final NodeConfig config;
    private final Metrics metrics;
    private final ExecutorService io;
    private final HttpClient client;
    private final ConcurrentHashMap<String, Long> failedUntil = new ConcurrentHashMap<>();
    public PeerClient(NodeConfig config, Metrics metrics) {
        this.config = config; this.metrics = metrics;
        io = Executors.newFixedThreadPool(4, Thread.ofPlatform().daemon().name(config.id() + "-client-", 0).factory());
        client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).executor(io)
                .connectTimeout(Duration.ofMillis(config.rpcTimeoutMs())).build();
    }
    public CompletableFuture<JsonNode> post(NodeAddress node, String path, Object body) {
        return post(node, path, body, System.nanoTime() + Duration.ofMillis(config.requestTimeoutMs()).toNanos());
    }
    public CompletableFuture<JsonNode> post(NodeAddress node, String path, Object body, long deadlineNanos) {
        try {
            long remaining = deadlineNanos - System.nanoTime();
            if (remaining <= 0) return CompletableFuture.failedFuture(new IOException("request deadline expired"));
            var request = HttpRequest.newBuilder(URI.create(origin(node) + path))
                    .timeout(Duration.ofNanos(Math.max(1, Math.min(Duration.ofMillis(config.rpcTimeoutMs()).toNanos(), remaining))))
                    .header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofByteArray(Json.bytes(body))).build();
            return send(node, request);
        } catch (RuntimeException | IOException e) { return CompletableFuture.failedFuture(e); }
    }
    public CompletableFuture<JsonNode> get(NodeAddress node, String path) {
        return send(node, HttpRequest.newBuilder(URI.create(origin(node) + path))
                .timeout(Duration.ofMillis(config.rpcTimeoutMs())).GET().build());
    }
    private static String origin(NodeAddress node) { return node.url().replaceAll("/$", ""); }
    private CompletableFuture<JsonNode> send(NodeAddress node, HttpRequest request) {
        long started = System.nanoTime();
        String operation = request.uri().getPath().replaceFirst("^/(internal|admin)/", "");
        return client.sendAsync(request, HttpResponse.BodyHandlers.ofByteArray()).thenApply(response -> {
            if (response.statusCode() < 200 || response.statusCode() >= 300)
                throw new CompletionException(new IOException("peer " + node.id() + " returned " + response.statusCode()));
            if (response.body().length > 8 * 1024 * 1024) throw new CompletionException(new IOException("peer response too large"));
            try { return Json.tree(response.body()); } catch (IOException e) { throw new CompletionException(e); }
        }).whenComplete((result, error) -> {
            if (error != null) {
                // Time from issuing the attempt until the caller learns it failed and may substitute.
                metrics.record("failure_detection", operation.isBlank() ? "rpc" : operation, System.nanoTime() - started);
                failedUntil.put(node.id(), System.nanoTime() + Duration.ofMillis(150).toNanos()); metrics.increment("rpc_failures");
            }
            else failedUntil.remove(node.id());
        });
    }
    public boolean isAvailable(NodeAddress node) { return failedUntil.getOrDefault(node.id(), 0L) < System.nanoTime(); }
    public Map<String, Long> failures() { return Map.copyOf(failedUntil); }
    public void close() { client.close(); io.shutdownNow(); }
}
