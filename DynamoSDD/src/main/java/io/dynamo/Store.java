package io.dynamo;

import java.io.IOException;
import java.util.List;
import java.util.Map;

/** Partition storage; every update reconciles causal siblings atomically per key. */
public interface Store extends AutoCloseable {
    record Hint(String target, int partition, String key, List<VersionedValue> versions, long createdAt) {
        public Hint { versions = List.copyOf(versions); }
    }

    List<VersionedValue> read(int partition, String key) throws IOException;
    void write(int partition, String key, List<VersionedValue> versions, boolean durable) throws IOException;
    /** Maintenance write (hint delivery, anti-entropy repair, transfer import): same semantics, separate SLI. */
    default void writeBackground(int partition, String key, List<VersionedValue> versions, boolean durable) throws IOException {
        write(partition, key, versions, durable);
    }
    void writeHint(String target, int partition, String key, List<VersionedValue> versions, boolean durable) throws IOException;
    Map<String, List<VersionedValue>> scan(int partition) throws IOException;
    List<Hint> hints() throws IOException;
    void deleteHint(Hint delivered) throws IOException;
    void flush() throws IOException;
    long nextCounter(String key, long minimum) throws IOException;
    byte[] getMetadata(String key) throws IOException;
    void putMetadata(String key, byte[] value) throws IOException;
    int bufferedCount();
    /** Release native resources without persisting the application's RAM buffer. */
    void crash() throws IOException;
    /** Persist the RAM buffer, then release native resources. */
    @Override void close() throws IOException;
}
