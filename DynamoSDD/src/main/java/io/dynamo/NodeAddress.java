package io.dynamo;

import java.net.URI;
import java.util.Objects;

/** Stable physical identity and advertised peer HTTP address. */
public record NodeAddress(String id, String url) {
    public NodeAddress {
        if (id == null || id.isBlank()) throw new IllegalArgumentException("Node ID must not be blank");
        Objects.requireNonNull(url, "Node URL");
        URI uri;
        try { uri = URI.create(url); }
        catch (IllegalArgumentException e) { throw new IllegalArgumentException("Invalid node URL", e); }
        if (!"http".equalsIgnoreCase(uri.getScheme()) || uri.getHost() == null || uri.getUserInfo() != null
                || uri.getQuery() != null || uri.getFragment() != null
                || !(uri.getPath().isEmpty() || uri.getPath().equals("/"))) {
            throw new IllegalArgumentException("Node URL must be an absolute HTTP origin");
        }
        url = uri.toString().replaceAll("/+$", "");
    }
}
