package io.dynamo;

import com.fasterxml.jackson.databind.JsonNode;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;

class ClusterTest {
    @TempDir Path directory;
    static final HttpClient CLIENT = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
    static int port() throws Exception { try (var s = new ServerSocket(0)) { return s.getLocalPort(); } }
    static NodeConfig config(Path dir, NodeAddress self, List<NodeAddress> nodes, int n, int r, int w, boolean background, String durability) {
        return new NodeConfig(self.id(), self.url(), dir.resolve(self.id()), nodes, List.of(), 16,
                n, r, w, -1, 2000, 99, 100, background, durability, "SEMANTIC", "http://localhost:3000");
    }
    static HttpResponse<byte[]> request(String url, String method, Object body) throws Exception {
        var b = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(5));
        if (body == null) b.method(method, HttpRequest.BodyPublishers.noBody());
        else b.header("Content-Type", "application/json").method(method, HttpRequest.BodyPublishers.ofByteArray(Json.bytes(body)));
        return CLIENT.send(b.build(), HttpResponse.BodyHandlers.ofByteArray());
    }
    static JsonNode json(HttpResponse<byte[]> response) throws Exception { return Json.tree(response.body()); }
    static void await(BooleanSupplier condition) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(12).toNanos();
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) Thread.sleep(30);
        assertTrue(condition.getAsBoolean(), "condition did not converge within 12 seconds");
    }
    static HttpResponse<byte[]> putEventually(String url, String key, String value) throws Exception {
        HttpResponse<byte[]> response = null;
        for (int i = 0; i < 12; i++) {
            response = request(url + "/v1/kv", "PUT", Map.of("key", key, "value", Base64.getEncoder().encodeToString(value.getBytes(StandardCharsets.UTF_8))));
            if (response.statusCode() == 200) return response;
            Thread.sleep(80);
        }
        fail("write did not succeed: " + new String(response.body(), StandardCharsets.UTF_8)); return response;
    }
    @Test void singleNodeBinaryContextAndErrors() throws Exception {
        var self = new NodeAddress("one", "http://localhost:" + port());
        try (var node = new DynamoNode(config(directory, self, List.of(self), 1, 1, 1, false, "REQUIRE_DURABLE_IN_W"))) {
            node.start();
            assertEquals(404, request(self.url() + "/v1/kv?key=missing", "GET", null).statusCode());
            assertEquals(200, putEventually(self.url(), "cart", "hello").statusCode());
            var read = request(self.url() + "/v1/kv?key=cart", "GET", null);
            assertEquals(200, read.statusCode()); assertEquals("aGVsbG8=", json(read).path("versions").get(0).path("value").asText());
            String context = json(read).path("context").asText();
            assertEquals(200, request(self.url() + "/v1/kv", "PUT", Map.of("key", "cart", "value", "", "context", context)).statusCode());
            assertEquals(1, json(request(self.url() + "/v1/kv?key=cart", "GET", null)).path("versions").size());
            assertEquals(400, request(self.url() + "/v1/kv", "PUT", Map.of("key", " ", "value", "")).statusCode());
            assertEquals(400, request(self.url() + "/v1/kv", "PUT", Map.of("key", "cart", "value", "AA==", "context", "corrupted")).statusCode());
            assertEquals(400, request(self.url() + "/v1/kv", "PUT", Map.of("key", "cart", "value", "***")).statusCode());
            String oversize = Base64.getEncoder().encodeToString(new byte[1_048_576]);
            assertEquals(413, request(self.url() + "/v1/kv", "PUT", Map.of("key", "cart", "value", oversize)).statusCode());
            var page = request(self.url() + "/", "GET", null); assertEquals(200, page.statusCode());
            assertTrue(new String(page.body(), StandardCharsets.UTF_8).contains("Dynamo"));
            assertEquals(405, request(self.url() + "/v1/kv", "DELETE", null).statusCode());
            assertTrue(node.metrics().collect().stream().anyMatch(m -> m.getName().contains("request")));
        }
    }
    @Test void fourNodesForwardFallbackAndQuorumFailure() throws Exception {
        var addresses = new ArrayList<NodeAddress>();
        for (int i = 0; i < 4; i++) addresses.add(new NodeAddress("n" + i, "http://localhost:" + port()));
        var nodes = new ArrayList<DynamoNode>();
        try {
            for (var address : addresses) { var node = new DynamoNode(config(directory, address, addresses, 3, 2, 2, false, "REQUIRE_DURABLE_IN_W")); node.start(); nodes.add(node); }
            String key = "forwarded"; var ring = new Ring(16, addresses); var preferred = ring.preferenceList(key);
            NodeAddress outsider = preferred.get(3);
            assertEquals(200, putEventually(outsider.url(), key, "value").statusCode());
            assertEquals(200, request(outsider.url() + "/v1/kv?key=" + key, "GET", null).statusCode());
            NodeAddress failed = preferred.get(0); DynamoNode failedNode = nodes.stream().filter(x -> x.config().id().equals(failed.id())).findFirst().orElseThrow(); failedNode.close();
            NodeAddress live = preferred.get(1);
            assertEquals(200, putEventually(live.url(), key, "after failure").statusCode());
            await(() -> { try { return nodes.stream().filter(x -> x.config().id().equals(outsider.id())).findFirst().orElseThrow().store().hints().stream().anyMatch(h -> h.target().equals(failed.id())); } catch (Exception e) { return false; } });
            nodes.stream().filter(x -> x.config().id().equals(preferred.get(2).id()) || x.config().id().equals(outsider.id())).forEach(DynamoNode::close);
            var unavailable = request(live.url() + "/v1/kv?key=" + key, "GET", null);
            assertEquals(503, unavailable.statusCode(), new String(unavailable.body()));
        } finally { for (var node : nodes) node.close(); }
    }
    @Test void concurrentSiblingsMergeAndRestartRootCounter() throws Exception {
        var self = new NodeAddress("persistent", "http://localhost:" + port()); var cfg = config(directory, self, List.of(self), 1, 1, 1, false, "REQUIRE_DURABLE_IN_W");
        long firstCounter;
        try (var node = new DynamoNode(cfg)) {
            node.start(); putEventually(self.url(), "k", "root");
            var value = json(request(self.url() + "/v1/kv?key=k", "GET", null));
            firstCounter = CausalContext.decode(value.path("context").asText()).clock().entries().get(self.id()).counter();
            var a = new VersionedValue(new byte[]{1}, new VectorClock(Map.of("a", new VectorClock.Entry(1, 1))), 1, "a");
            var b = new VersionedValue(new byte[]{2}, new VectorClock(Map.of("b", new VectorClock.Entry(1, 1))), 1, "b");
            node.store().write(new Ring(16, List.of(self)).partition("siblings"), "siblings", List.of(a, b), true);
            var siblings = json(request(self.url() + "/v1/kv?key=siblings", "GET", null)); assertEquals(2, siblings.path("versions").size());
            assertEquals(200, request(self.url() + "/v1/kv", "PUT", Map.of("key", "siblings", "value", "Aw==", "context", siblings.path("context").asText())).statusCode());
            assertEquals(1, json(request(self.url() + "/v1/kv?key=siblings", "GET", null)).path("versions").size());
        }
        try (var node = new DynamoNode(cfg)) {
            node.start(); putEventually(self.url(), "k", "fresh root");
            var value = json(request(self.url() + "/v1/kv?key=k", "GET", null));
            assertTrue(CausalContext.decode(value.path("context").asText()).clock().entries().get(self.id()).counter() > firstCounter);
        }
    }
}
