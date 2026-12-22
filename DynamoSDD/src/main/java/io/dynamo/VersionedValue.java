package io.dynamo;

import java.util.Arrays;
import java.util.Objects;

/** Value bytes are copied on construction and access so repair snapshots cannot mutate. */
public record VersionedValue(byte[] value, VectorClock clock, long timestamp, String writer) {
    public VersionedValue {
        Objects.requireNonNull(value, "Value");
        Objects.requireNonNull(clock, "Clock");
        if (value.length >= 1_048_576) throw new IllegalArgumentException("Value must be smaller than 1 MiB");
        if (timestamp < 0 || writer == null || writer.isBlank()) throw new IllegalArgumentException("Invalid version metadata");
        value = value.clone();
    }
    @Override public byte[] value() { return value.clone(); }
    @Override public boolean equals(Object obj) {
        return obj instanceof VersionedValue other && Arrays.equals(value, other.value)
                && clock.equals(other.clock) && timestamp == other.timestamp && writer.equals(other.writer);
    }
    @Override public int hashCode() { return Objects.hash(Arrays.hashCode(value), clock, timestamp, writer); }
}
