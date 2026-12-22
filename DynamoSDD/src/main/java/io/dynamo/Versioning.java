package io.dynamo;

import java.util.*;

/** Server-side reconciliation drops only strict ancestors, preserving every sibling. */
public final class Versioning {
    private Versioning() { }
    public static List<VersionedValue> reconcile(Collection<VersionedValue> versions) {
        var unique = new ArrayList<>(new LinkedHashSet<>(versions));
        var leaves = new ArrayList<VersionedValue>();
        for (var version : unique) {
            boolean dominated = false;
            for (var other : unique) {
                if (version.clock().compare(other.clock()) == VectorClock.Compare.BEFORE) {
                    dominated = true; break;
                }
            }
            if (!dominated) leaves.add(version);
        }
        leaves.sort(Comparator.comparingLong(VersionedValue::timestamp).thenComparing(VersionedValue::writer)
                .thenComparing(v -> HexFormat.of().formatHex(v.value())).thenComparing(v -> v.clock().entries().toString()));
        return List.copyOf(leaves);
    }
    public static List<VersionedValue> lww(Collection<VersionedValue> versions) {
        var leaves = reconcile(versions);
        return leaves.isEmpty() ? List.of() : List.of(leaves.getLast());
    }
}
