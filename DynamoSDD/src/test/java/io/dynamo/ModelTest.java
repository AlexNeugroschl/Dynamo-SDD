package io.dynamo;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.charset.StandardCharsets;
import java.util.*;
import org.junit.jupiter.api.Test;

class ModelTest {
    private static VectorClock clock(String node, long counter) {
        return new VectorClock(Map.of(node, new VectorClock.Entry(counter, counter)));
    }
    private static VersionedValue value(String text, VectorClock clock, long time, String writer) {
        return new VersionedValue(text.getBytes(StandardCharsets.UTF_8), clock, time, writer);
    }

    @Test void vectorComparisonAndCombinedContextPreserveCausality() {
        var a = clock("a", 1);
        var b = a.increment("b", 1, 2, 10);
        var concurrent = clock("c", 1);
        assertEquals(VectorClock.Compare.BEFORE, a.compare(b));
        assertEquals(VectorClock.Compare.AFTER, b.compare(a));
        assertEquals(VectorClock.Compare.EQUAL, a.compare(clock("a", 1)));
        assertEquals(VectorClock.Compare.CONCURRENT, b.compare(concurrent));
        var merged = VectorClock.merge(List.of(b, concurrent));
        assertEquals(VectorClock.Compare.AFTER, merged.compare(b));
        assertEquals(VectorClock.Compare.AFTER, merged.compare(concurrent));
        assertEquals(3, merged.entries().size());
    }

    @Test void clockIsImmutableAndValidatesMonotonicCounters() {
        var source = new HashMap<String, VectorClock.Entry>();
        source.put("a", new VectorClock.Entry(1, 1));
        var a = new VectorClock(source);
        source.clear();
        assertEquals(1, a.entries().size());
        assertThrows(UnsupportedOperationException.class, () -> a.entries().clear());
        assertThrows(IllegalArgumentException.class, () -> a.increment("a", 1, 3, 10));
        assertThrows(IllegalArgumentException.class, () -> new VectorClock.Entry(0, 0));
        assertThrows(IllegalArgumentException.class, () -> VectorClock.empty().increment("a", 1, 0, 0));
    }

    @Test void truncationEvictsOldestAndExposesFalseConcurrency() {
        VectorClock all = VectorClock.empty();
        for (int i = 0; i < 10; i++) all = all.increment("n" + i, 1, i, 10);
        var ancestor = all;
        var truncated = all.increment("new", 1, 20, 10);
        assertEquals(10, truncated.entries().size());
        assertFalse(truncated.entries().containsKey("n0"));
        assertEquals(VectorClock.Compare.CONCURRENT, ancestor.compare(truncated));
    }

    @Test void reconcileDropsAncestorsDeduplicatesAndKeepsSiblings() {
        var a = value("old", clock("a", 1), 1, "a");
        var b = value("new", a.clock().increment("a", 2, 2, 10), 2, "a");
        var c = value("other", clock("b", 1), 3, "b");
        var leaves = Versioning.reconcile(List.of(a, b, c, b));
        assertEquals(2, leaves.size());
        assertTrue(leaves.containsAll(List.of(b, c)));
        var merged = value("merged", VectorClock.merge(leaves.stream().map(VersionedValue::clock).toList())
                .increment("a", 3, 4, 10), 4, "a");
        assertEquals(List.of(merged), Versioning.reconcile(List.of(a, b, c, merged)));
        assertEquals(List.of(c), Versioning.lww(List.of(b, c)));
    }

    @Test void valueBytesAreDefensiveAndEqualClocksCannotDropDifferentBytes() {
        var bytes = new byte[] {42};
        var a = new VersionedValue(bytes, clock("a", 1), 1, "a");
        bytes[0] = 0;
        assertArrayEquals(new byte[] {42}, a.value());
        a.value()[0] = 0;
        assertArrayEquals(new byte[] {42}, a.value());
        var different = value("different", a.clock(), 1, "a");
        assertEquals(2, Versioning.reconcile(List.of(a, different)).size());
        assertThrows(IllegalArgumentException.class,
                () -> new VersionedValue(new byte[1_048_576], a.clock(), 1, "a"));
        assertEquals(0, value("", a.clock(), 1, "a").value().length);
    }

    @Test void ringUsesUnsignedMd5FixedPartitionsAndDistinctClockwiseHosts() {
        var nodes = List.of(new NodeAddress("c", "http://localhost:9003"),
                new NodeAddress("a", "http://localhost:9001"), new NodeAddress("b", "http://localhost:9002"));
        var ring = new Ring(256, nodes);
        // MD5("hello") = 5d41402abc4b2a76b9719d911017c592.
        assertEquals(0x5d, ring.partition("hello"));
        assertEquals(3, new HashSet<>(ring.preferenceList("hello")).size());
        assertEquals("b", ring.preferenceList("hello").getFirst().id());
        var counts = new HashMap<String, Integer>();
        ring.assignments().values().forEach(id -> counts.merge(id, 1, Integer::sum));
        assertTrue(Collections.max(counts.values()) - Collections.min(counts.values()) <= 1);
        assertEquals(3, ring.owners(0, 9).size());
        assertThrows(IllegalArgumentException.class, () -> new Ring(255, nodes));
        assertThrows(IllegalArgumentException.class, () -> new Ring(256, List.of(nodes.getFirst(), nodes.getFirst())));
        assertThrows(IllegalArgumentException.class, () -> new NodeAddress("", "http://localhost:1"));
        assertThrows(IllegalArgumentException.class, () -> new NodeAddress("x", "relative"));
    }

    @Test void uniformKeysKeepBalancedPrimaryDistribution() {
        var ring = new Ring(256, List.of(new NodeAddress("a", "http://localhost:1"),
                new NodeAddress("b", "http://localhost:2"), new NodeAddress("c", "http://localhost:3"),
                new NodeAddress("d", "http://localhost:4")));
        var counts = new HashMap<String, Integer>();
        for (int i = 0; i < 40_000; i++) counts.merge(ring.preferenceList("key-" + i).getFirst().id(), 1, Integer::sum);
        counts.values().forEach(count -> assertTrue(Math.abs(count - 10_000) <= 1_500, "uniform-key sample=" + count));
    }
}
