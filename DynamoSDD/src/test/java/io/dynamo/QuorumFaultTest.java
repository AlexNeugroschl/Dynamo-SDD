package io.dynamo;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

/** Deterministic protocol faults use real HTTP; storage is always real RocksDB. */
class QuorumFaultTest {
    @TempDir Path directory;

    private static final class Peer implements AutoCloseable {
        final HttpServer server;
        final java.util.concurrent.ExecutorService executor = Executors.newCachedThreadPool();
        final NodeAddress address;
        final AtomicReference<List<VersionedValue>> values = new AtomicReference<>(List.of());
        final AtomicInteger writes = new AtomicInteger();
        volatile CountDownLatch durableGate;
        volatile CountDownLatch readGate;
        volatile CountDownLatch bufferedAck;
        volatile CountDownLatch readEntered;
        volatile boolean failDurable;

        Peer(String id) throws IOException {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 20);
            address = new NodeAddress(id, "http://127.0.0.1:" + server.getAddress().getPort());
            server.setExecutor(executor);
            server.createContext("/", exchange -> {
                try {
                    var body = Json.tree(exchange.getRequestBody().readAllBytes());
                    String path = exchange.getRequestURI().getPath();
                    if (path.equals("/internal/write")) {
                        boolean durable = body.path("durable").asBoolean();
                        if (durable && failDurable) {
                            exchange.sendResponseHeaders(503, -1); return;
                        }
                        if (durable && durableGate != null) durableGate.await(3, TimeUnit.SECONDS);
                        List<VersionedValue> incoming = Json.MAPPER.convertValue(body.path("versions"),
                                new com.fasterxml.jackson.core.type.TypeReference<List<VersionedValue>>() {});
                        values.updateAndGet(existing -> {
                            var merged = new ArrayList<>(existing); merged.addAll(incoming);
                            return Versioning.reconcile(merged);
                        });
                        writes.incrementAndGet();
                    } else if (path.equals("/internal/read")) {
                        if (readEntered != null) readEntered.countDown();
                        if (readGate != null) readGate.await(3, TimeUnit.SECONDS);
                    }
                    byte[] response = Json.bytes(path.equals("/internal/read") ? Map.of("versions", values.get()) : Map.of("ok", true));
                    exchange.getResponseHeaders().set("Content-Type", "application/json");
                    exchange.sendResponseHeaders(200, response.length);
                    exchange.getResponseBody().write(response);
                    if (path.equals("/internal/write") && !body.path("durable").asBoolean() && bufferedAck != null) bufferedAck.countDown();
                } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                finally { exchange.close(); }
            });
            server.start();
        }
        @Override public void close() { server.stop(0); executor.shutdownNow(); }
    }

    private final class Fixture implements AutoCloseable {
        final Metrics metrics = new Metrics("coordinator", -1);
        final Store store;
        final PeerClient client;
        final java.util.concurrent.ExecutorService storage = Executors.newFixedThreadPool(3);
        final java.util.concurrent.ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);
        final Ring ring;
        final QuorumCoordinator coordinator;
        final NodeConfig config;
        Fixture(List<NodeAddress> nodes, int n, int r, int w, boolean strict, Executor override) throws Exception {
            var self = nodes.stream().filter(node -> node.id().equals("coordinator")).findFirst().orElseThrow();
            config = new NodeConfig(self.id(), self.url(), directory.resolve("db"), nodes, List.of(), 16, n, r, w,
                    -1, 2000, 99, 100, false, strict ? "REQUIRE_DURABLE_IN_W" : "ANY_W", "SEMANTIC", "http://localhost:3000");
            store = new RocksStore(config.dataDir(), 16, metrics);
            client = new PeerClient(config, metrics);
            ring = new Ring(16, nodes);
            coordinator = new QuorumCoordinator(config, () -> ring, store, client, metrics,
                    override == null ? storage : override, scheduler);
            for (NodeAddress node : nodes) if (!node.id().equals(config.id())) {
                // Warm real connections before testing sub-100ms protocol windows.
                for (int attempt = 0; attempt < 8; attempt++) {
                    try { client.post(node, "/warm", Map.of()).get(1, TimeUnit.SECONDS); break; }
                    catch (Exception e) { if (attempt == 7) throw e; }
                }
            }
        }
        String keyWithPrimary(String node) {
            for (int i = 0; i < 10000; i++) {
                String key = "key-" + i;
                if (ring.preferenceList(key).getFirst().id().equals(node)) return key;
            }
            throw new AssertionError("no primary key found");
        }
        CompletableFuture<String> put(String key) {
            return CompletableFuture.supplyAsync(() -> {
                try { return coordinator.put(key, new byte[]{1}, new CausalContext(VectorClock.empty(), null), deadline()); }
                catch (IOException e) { throw new CompletionException(e); }
            });
        }
        @Override public void close() throws Exception {
            client.close(); scheduler.shutdownNow(); storage.shutdownNow();
            storage.awaitTermination(2, TimeUnit.SECONDS); store.close(); metrics.close();
        }
    }

    private static long deadline() { return System.nanoTime() + Duration.ofSeconds(2).toNanos(); }
    private static NodeAddress self() { return new NodeAddress("coordinator", "http://127.0.0.1:1"); }

    @Test void anyWReturnsWhileDesignatedDurableReplicaIsStillBlocked() throws Exception {
        try (Peer durable = new Peer("a"); Peer buffered = new Peer("b");
             Fixture f = new Fixture(List.of(durable.address, buffered.address, self()), 3, 2, 2, false, null)) {
            CountDownLatch gate = new CountDownLatch(1); durable.durableGate = gate;
            try {
                String key = f.keyWithPrimary(durable.address.id());
                String context = f.put(key).get(1, TimeUnit.SECONDS);
                assertFalse(context.isBlank());
                assertEquals(1, gate.getCount(), "ANY_W unexpectedly waited for fsync");
                assertEquals(0, durable.writes.get());
                assertEquals(1, f.store.read(f.ring.partition(key), key).size());
            } finally { gate.countDown(); }
        }
    }

    @Test void strictModeWaitsUntilSomeReplicaConfirmsDurability() throws Exception {
        try (Peer durable = new Peer("a"); Peer buffered = new Peer("b");
             Fixture f = new Fixture(List.of(durable.address, buffered.address, self()), 3, 2, 2, true, null)) {
            CountDownLatch gate = new CountDownLatch(1);
            durable.durableGate = gate; buffered.durableGate = gate;
            buffered.bufferedAck = new CountDownLatch(1);
            try {
                var result = f.put(f.keyWithPrimary(durable.address.id()));
                assertTrue(buffered.bufferedAck.await(1, TimeUnit.SECONDS));
                assertFalse(result.isDone(), "strict write returned with only buffered acknowledgments");
                gate.countDown();
                assertFalse(result.get(1, TimeUnit.SECONDS).isBlank());
            } finally { gate.countDown(); }
        }
    }

    @Test void strictModePromotesAnAcknowledgedReplicaAfterDurableTargetFails() throws Exception {
        try (Peer durable = new Peer("a"); Peer buffered = new Peer("b");
             Fixture f = new Fixture(List.of(durable.address, buffered.address, self()), 3, 2, 2, true, null)) {
            durable.failDurable = true;
            String key = f.keyWithPrimary(durable.address.id());
            assertFalse(f.put(key).get(2, TimeUnit.SECONDS).isBlank());
            boolean durableLocal = f.store.bufferedCount() == 0;
            assertTrue(durableLocal || buffered.writes.get() >= 2, "no fallback replica received a durable promotion");
        }
    }

    @Test void synchronousLocalStageFailureCannotFailBeforeOtherSlotsLaunch() throws Exception {
        AtomicBoolean rejectFirst = new AtomicBoolean(true);
        Executor rejecting = task -> {
            if (rejectFirst.getAndSet(false)) throw new java.util.concurrent.RejectedExecutionException("injected full local stage");
            task.run();
        };
        try (Peer a = new Peer("a"); Peer b = new Peer("b");
             Fixture f = new Fixture(List.of(self(), a.address, b.address), 3, 2, 2, false, rejecting)) {
            String key = f.keyWithPrimary("coordinator");
            assertFalse(f.put(key).get(2, TimeUnit.SECONDS).isBlank());
            assertEquals(1, a.writes.get()); assertEquals(1, b.writes.get());
        }
    }

    @Test void insufficientDistinctPhysicalNodesFailExplicitly() throws Exception {
        try (Fixture f = new Fixture(List.of(self()), 3, 2, 2, false, null)) {
            assertThrows(QuorumCoordinator.Unavailable.class,
                    () -> f.coordinator.get("missing", deadline()));
            assertThrows(IllegalArgumentException.class, () -> new NodeConfig("coordinator", self().url(), directory,
                    List.of(self(), new NodeAddress("duplicate", self().url())), List.of(), 16, 3, 2, 2,
                    -1, 2000, 99, 100, false, "ANY_W", "SEMANTIC", "http://localhost:3000"));
        }
    }

    @Test void requestDeadlineFailsWhileAReplicaRemainsBlocked() throws Exception {
        try (Peer peer = new Peer("a");
             Fixture f = new Fixture(List.of(self(), peer.address), 2, 2, 2, false, null)) {
            CountDownLatch gate = new CountDownLatch(1); peer.readGate = gate;
            try {
                assertTimeout(Duration.ofSeconds(1), () -> assertThrows(QuorumCoordinator.Unavailable.class,
                        () -> f.coordinator.get("key", System.nanoTime() + Duration.ofMillis(30).toNanos())));
            } finally { gate.countDown(); }
        }
    }

    @Test void readRepairIncludesResponsesArrivingAfterTheInitialRepairWindow() throws Exception {
        try (Peer fast = new Peer("a"); Peer late = new Peer("b");
             Fixture f = new Fixture(List.of(self(), fast.address, late.address), 3, 2, 2, false, null)) {
            String key = "late-repair";
            var old = new VersionedValue(new byte[]{1}, VectorClock.empty().increment("writer", 1, 1, 10), 1, "writer");
            var fresh = new VersionedValue(new byte[]{2}, VectorClock.empty().increment("writer", 2, 2, 10), 2, "writer");
            f.store.write(f.ring.partition(key), key, List.of(fresh), true);
            fast.values.set(List.of(fresh)); late.values.set(List.of(old));
            CountDownLatch gate = new CountDownLatch(1); late.readGate = gate;
            late.readEntered = new CountDownLatch(1);
            try {
                var read = f.coordinator.get(key, deadline());
                assertEquals(List.of(fresh), read.versions());
                assertTrue(late.readEntered.await(1, TimeUnit.SECONDS));
                read.afterResponse().run();
                // The protocol's first repair runs at 40ms; release at 60ms (<99ms RPC timeout).
                Thread.sleep(60);
                gate.countDown();
                long until = System.nanoTime() + Duration.ofSeconds(2).toNanos();
                while (!late.values.get().equals(List.of(fresh)) && System.nanoTime() < until) Thread.sleep(10);
                assertEquals(List.of(fresh), late.values.get(), "late stale replica was never repaired");
                assertTrue(late.writes.get() > 0);
            } finally { gate.countDown(); }
        }
    }
}
