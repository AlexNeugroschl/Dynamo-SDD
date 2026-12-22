package io.dynamo;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;

public record NodeConfig(String id, String url, Path dataDir, List<NodeAddress> nodes,
        List<String> seeds, int partitions, int n, int r, int w, int metricsPort,
        int requestTimeoutMs, int rpcTimeoutMs, int flushIntervalMs, boolean background,
        String durableMode, String conflictMode, String grafanaUrl) {
    public NodeConfig {
        if (id == null || id.isBlank()) throw new IllegalArgumentException("id must be nonblank");
        validateUrl(url);
        if (dataDir == null) throw new IllegalArgumentException("dataDir is required");
        if (partitions < 1 || partitions > 65536 || (partitions & (partitions - 1)) != 0)
            throw new IllegalArgumentException("partitions must be a power of two in 1..65536");
        if (n < 1 || r < 1 || w < 1 || r > n || w > n) throw new IllegalArgumentException("require 1 <= r,w <= n");
        if (requestTimeoutMs < 1 || requestTimeoutMs > 30_000 || rpcTimeoutMs < 1 || rpcTimeoutMs >= 100)
            throw new IllegalArgumentException("request timeout must be 1..30000ms; RPC timeout 1..99ms");
        if (flushIntervalMs < 1 || metricsPort < -1 || metricsPort > 65535)
            throw new IllegalArgumentException("invalid flush interval or metrics port");
        if (!List.of("ANY_W", "REQUIRE_DURABLE_IN_W").contains(durableMode)) throw new IllegalArgumentException("invalid durableMode");
        if (!List.of("SEMANTIC", "LWW").contains(conflictMode)) throw new IllegalArgumentException("invalid conflictMode");
        nodes = List.copyOf(nodes); seeds = List.copyOf(seeds);
        var ids = new HashSet<String>(); var urls = new HashSet<String>();
        for (var node : nodes) {
            if (!ids.add(node.id()) || !urls.add(node.url())) throw new IllegalArgumentException("duplicate physical node id or URL");
        }
        if (nodes.isEmpty() && seeds.isEmpty()) throw new IllegalArgumentException("nodes or seeds are required");
        for (var seed : seeds) validateUrl(seed);
        validateLink(grafanaUrl);
        if (r + w <= n) System.err.println("WARNING: weak quorum r+w<=n; stale reads are possible");
    }
    static void validateUrl(String value) {
        try {
            URI uri = URI.create(value);
            if (!"http".equals(uri.getScheme()) || uri.getHost() == null || uri.getUserInfo() != null
                    || uri.getQuery() != null || uri.getFragment() != null
                    || (uri.getPath() != null && !uri.getPath().isEmpty() && !"/".equals(uri.getPath())))
                throw new IllegalArgumentException();
        } catch (RuntimeException e) { throw new IllegalArgumentException("expected absolute HTTP origin: " + value); }
    }
    /** Grafana is only linked from the console, so a dashboard path is allowed; credentials, query and fragment are not. */
    static void validateLink(String value) {
        try {
            URI uri = URI.create(value);
            if (!List.of("http", "https").contains(uri.getScheme()) || uri.getHost() == null || uri.getUserInfo() != null
                    || uri.getQuery() != null || uri.getFragment() != null) throw new IllegalArgumentException();
        } catch (RuntimeException e) { throw new IllegalArgumentException("expected absolute HTTP(S) link without credentials: " + value); }
    }
    public NodeAddress self() { return new NodeAddress(id, url); }
    public boolean strictDurability() { return durableMode.equals("REQUIRE_DURABLE_IN_W"); }
    public static NodeConfig load(Path path) throws IOException {
        JsonNode j = Json.tree(Files.readAllBytes(path));
        List<NodeAddress> nodes = new ArrayList<>();
        for (var v : j.path("nodes")) nodes.add(Json.MAPPER.treeToValue(v, NodeAddress.class));
        List<String> seeds = new ArrayList<>(); for (var v : j.path("seeds")) seeds.add(v.asText());
        return new NodeConfig(j.path("id").asText(), j.path("url").asText(), Path.of(j.path("dataDir").asText("data/" + j.path("id").asText())),
                nodes, seeds, j.path("partitions").asInt(256), j.path("n").asInt(3), j.path("r").asInt(2), j.path("w").asInt(2),
                j.path("metricsPort").asInt(-1), j.path("requestTimeoutMs").asInt(180), j.path("rpcTimeoutMs").asInt(80),
                j.path("flushIntervalMs").asInt(100), j.path("background").asBoolean(true),
                j.path("durableMode").asText("ANY_W"), j.path("conflictMode").asText("SEMANTIC"),
                j.path("grafanaUrl").asText("http://localhost:3000"));
    }
}
