package io.dynamo;

import java.util.*;

/** Immutable causal counters; timestamps affect eviction, never causal ordering. */
public record VectorClock(Map<String, Entry> entries) {
    public enum Compare { BEFORE, AFTER, EQUAL, CONCURRENT }
    public record Entry(long counter, long timestamp) {
        public Entry {
            if (counter <= 0 || timestamp < 0) throw new IllegalArgumentException("Invalid clock entry");
        }
    }

    public VectorClock {
        Objects.requireNonNull(entries, "Clock entries");
        var copy = new TreeMap<String, Entry>();
        entries.forEach((node, entry) -> {
            if (node == null || node.isBlank() || entry == null) throw new IllegalArgumentException("Invalid clock node");
            copy.put(node, entry);
        });
        entries = Collections.unmodifiableMap(copy);
    }

    public static VectorClock empty() { return new VectorClock(Map.of()); }

    public static VectorClock merge(Collection<VectorClock> clocks) {
        var merged = new TreeMap<String, Entry>();
        for (var clock : clocks) for (var entry : clock.entries.entrySet()) {
            merged.merge(entry.getKey(), entry.getValue(), (a,b) -> a.counter > b.counter ? a
                    : b.counter > a.counter ? b : new Entry(a.counter, Math.max(a.timestamp, b.timestamp)));
        }
        return new VectorClock(merged);
    }

    /** Counter is allocated durably by Store; this method does not allocate it. */
    public VectorClock increment(String node, long counter, long timestamp, int cap) {
        if (node == null || node.isBlank() || cap < 1) throw new IllegalArgumentException("Invalid node/cap");
        var old = entries.get(node);
        if (counter <= 0 || (old != null && counter <= old.counter))
            throw new IllegalArgumentException("Clock counter must increase");
        var next = new TreeMap<>(entries);
        next.put(node, new Entry(counter, timestamp));
        while (next.size() > cap) {
            // Stable tie-break gives identical truncation on every replica.
            var oldest = next.entrySet().stream().min(Comparator
                    .<Map.Entry<String, Entry>>comparingLong(e -> e.getValue().timestamp)
                    .thenComparing(Map.Entry::getKey)).orElseThrow();
            next.remove(oldest.getKey());
        }
        return new VectorClock(next);
    }

    public Compare compare(VectorClock other) {
        boolean lower = false, higher = false;
        var nodes = new HashSet<>(entries.keySet()); nodes.addAll(other.entries.keySet());
        for (var node : nodes) {
            long a = entries.containsKey(node) ? entries.get(node).counter : 0;
            long b = other.entries.containsKey(node) ? other.entries.get(node).counter : 0;
            lower |= a < b; higher |= a > b;
            if (lower && higher) return Compare.CONCURRENT;
        }
        return lower ? Compare.BEFORE : higher ? Compare.AFTER : Compare.EQUAL;
    }
}
