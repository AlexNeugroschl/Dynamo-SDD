package io.dynamo;

import java.io.IOException;
import java.util.Base64;

public record CausalContext(VectorClock clock, String coordinator) {
    public CausalContext { if (clock == null) throw new IllegalArgumentException("context clock required"); }
    public static CausalContext empty() { return new CausalContext(VectorClock.empty(), null); }
    public String encode() throws IOException { return Base64.getUrlEncoder().withoutPadding().encodeToString(Json.bytes(this)); }
    public static CausalContext decode(String text) {
        if (text == null || text.isEmpty()) return empty();
        if (text.length() > 65536) throw new IllegalArgumentException("causal context too large");
        try {
            CausalContext context = Json.read(Base64.getUrlDecoder().decode(text), CausalContext.class);
            if (context.clock().entries().size() > 1024) throw new IllegalArgumentException("too many clock entries");
            return context;
        } catch (IOException | RuntimeException e) { throw new IllegalArgumentException("malformed causal context"); }
    }
}
