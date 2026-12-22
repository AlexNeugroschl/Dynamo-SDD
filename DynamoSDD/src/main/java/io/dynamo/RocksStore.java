package io.dynamo;

import org.rocksdb.BlockBasedTableConfig;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.DBOptions;
import org.rocksdb.LRUCache;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.RocksIterator;
import org.rocksdb.WriteBatch;
import org.rocksdb.WriteOptions;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/** Real RocksDB storage, isolated column families and an explicit application buffer. */
public final class RocksStore implements Store {
    static { RocksDB.loadLibrary(); }
    private static final String HINTS = "hints";
    private static final String METADATA = "metadata";
    private static final byte[] COUNTER_KEY = bytes("internal:counter-reservation");
    private static final long COUNTER_BLOCK = 1024;
    private final int partitions;
    private final Metrics metrics;
    private final RocksDB db;
    private final DBOptions options;
    private final ColumnFamilyOptions familyOptions;
    private final LRUCache cache;
    private final WriteOptions sync = new WriteOptions().setSync(true).setDisableWAL(false);
    private final WriteOptions async = new WriteOptions().setSync(false).setDisableWAL(false);
    private final ConcurrentHashMap<String, ColumnFamilyHandle> families = new ConcurrentHashMap<>();
    private static final byte[] FLUSH_MARKER = bytes("internal:flush-marker");
    private final ConcurrentHashMap<BufferKey, Buffered> buffer = new ConcurrentHashMap<>();
    /*
     * Two lock levels per key stripe (always acquired disk -> memory, disk stripes in ascending order):
     * - stripes guard the in-memory buffer view and are never held across an fsync, so buffered
     *   writes and reads only ever wait for memory work;
     * - diskStripes order RocksDB writes per key so a stale flush snapshot can never land in the
     *   WAL after a newer durable write of the same key.
     */
    private final Object[] stripes = new Object[128];
    private final ReentrantLock[] diskStripes = new ReentrantLock[128];
    private final Object familyLock = new Object();
    private final Object counterLock = new Object();
    private final ReentrantReadWriteLock lifecycle = new ReentrantReadWriteLock();
    private boolean closed;
    private long nextCounter;
    private long reservedCounter;

    private record BufferKey(String target, int partition, String key) {}
    private record Buffered(List<VersionedValue> versions, long createdAt) {}
    public record StoredVersions(List<VersionedValue> versions) {}
    @FunctionalInterface private interface IOCall<T> { T run() throws IOException; }

    public RocksStore(Path directory, int partitions, Metrics metrics) throws IOException {
        if (partitions < 1) throw new IllegalArgumentException("partitions must be positive");
        this.partitions = partitions;
        this.metrics = Objects.requireNonNull(metrics);
        for (int i = 0; i < stripes.length; i++) { stripes[i] = new Object(); diskStripes[i] = new ReentrantLock(); }
        RocksDB.loadLibrary();
        Files.createDirectories(directory);
        cache = new LRUCache(8 * 1024 * 1024);
        familyOptions = new ColumnFamilyOptions().setWriteBufferSize(256 * 1024)
                .setMaxWriteBufferNumber(2)
                .setTableFormatConfig(new BlockBasedTableConfig().setBlockCache(cache));
        options = new DBOptions().setCreateIfMissing(true).setCreateMissingColumnFamilies(true)
                .setMaxOpenFiles(128).setMaxBackgroundJobs(2);
        RocksDB opened = null;
        try {
            List<byte[]> names;
            if (Files.exists(directory.resolve("CURRENT"))) {
                try (Options listing = new Options()) {
                    names = new ArrayList<>(RocksDB.listColumnFamilies(listing, directory.toString()));
                }
            } else {
                names = new ArrayList<>(List.of(RocksDB.DEFAULT_COLUMN_FAMILY));
            }
            // Create every partition family at open, in one batch: lazy creation rewrites the
            // OPTIONS file under the DB mutex per family (~60-100ms each), stalling all writers.
            List<String> required = new ArrayList<>(List.of(HINTS, METADATA));
            for (int partition = 0; partition < partitions; partition++) required.add("partition-" + partition);
            var present = new java.util.HashSet<String>();
            names.forEach(name -> present.add(text(name)));
            for (String name : required) if (present.add(name)) names.add(bytes(name));
            List<ColumnFamilyDescriptor> descriptors = names.stream()
                    .map(name -> new ColumnFamilyDescriptor(name, familyOptions)).toList();
            List<ColumnFamilyHandle> handles = new ArrayList<>();
            opened = RocksDB.open(options, directory.toString(), descriptors, handles);
            for (int i = 0; i < names.size(); i++) families.put(text(names.get(i)), handles.get(i));
            db = opened;
            byte[] reservation = db.get(families.get(METADATA), COUNTER_KEY);
            if (reservation != null && reservation.length != Long.BYTES) throw new IOException("invalid counter reservation metadata");
            reservedCounter = reservation == null ? 0 : ByteBuffer.wrap(reservation).getLong();
            if (reservedCounter < 0) throw new IOException("invalid negative counter reservation");
            nextCounter = reservedCounter;
        } catch (RocksDBException | IOException | RuntimeException e) {
            families.values().forEach(ColumnFamilyHandle::close);
            if (opened != null) opened.close();
            sync.close();
            async.close();
            options.close();
            familyOptions.close();
            cache.close();
            throw new IOException("cannot open RocksDB at " + directory, e);
        }
    }

    private static byte[] bytes(String value) { return value.getBytes(StandardCharsets.UTF_8); }
    private static String text(byte[] value) { return new String(value, StandardCharsets.UTF_8); }

    private <T> T access(IOCall<T> operation) throws IOException {
        lifecycle.readLock().lock();
        try {
            if (closed) throw new IOException("store is closed");
            return operation.run();
        } finally {
            lifecycle.readLock().unlock();
        }
    }

    private void validate(int partition, String key) {
        if (partition < 0 || partition >= partitions) throw new IllegalArgumentException("partition out of bounds");
        if (key == null || key.isBlank()) throw new IllegalArgumentException("key must not be blank");
    }

    private int stripeIndex(int partition, String key) {
        return (31 * partition + key.hashCode()) & (stripes.length - 1);
    }

    private Object stripe(int partition, String key) { return stripes[stripeIndex(partition, key)]; }

    private ColumnFamilyHandle primary(int partition, boolean create) throws IOException {
        String name = "partition-" + partition;
        ColumnFamilyHandle handle = families.get(name);
        if (handle != null || !create) return handle;
        synchronized (familyLock) {
            handle = families.get(name);
            if (handle == null) {
                try {
                    handle = db.createColumnFamily(new ColumnFamilyDescriptor(bytes(name), familyOptions));
                    families.put(name, handle);
                } catch (RocksDBException e) {
                    throw new IOException("cannot create partition " + partition, e);
                }
            }
            return handle;
        }
    }

    private byte[] getRaw(ColumnFamilyHandle family, byte[] key) throws IOException {
        if (family == null) return null;
        try { return db.get(family, key); }
        catch (RocksDBException e) { throw new IOException("RocksDB read failed", e); }
    }

    private void putRaw(ColumnFamilyHandle family, byte[] key, byte[] value, boolean durable) throws IOException {
        try { db.put(family, durable ? sync : async, key, value); }
        catch (RocksDBException e) { throw new IOException("RocksDB write failed", e); }
    }

    private static String hintPrefix(int partition, String key) {
        return partition + ":" + Base64.getUrlEncoder().withoutPadding().encodeToString(bytes(key)) + ":";
    }

    private static byte[] hintKey(BufferKey key) {
        return bytes(hintPrefix(key.partition(), key.key())
                + Base64.getUrlEncoder().withoutPadding().encodeToString(bytes(key.target())));
    }

    private Buffered stored(BufferKey key) throws IOException {
        if (key.target() == null) {
            byte[] data = getRaw(primary(key.partition(), false), bytes(key.key()));
            return data == null ? null : new Buffered(Json.read(data, StoredVersions.class).versions(), 0);
        }
        byte[] data = getRaw(families.get(HINTS), hintKey(key));
        if (data == null) return null;
        Hint hint = Json.read(data, Hint.class);
        return new Buffered(hint.versions(), hint.createdAt());
    }

    private Buffered current(BufferKey key) throws IOException {
        Buffered pending = buffer.get(key);
        return pending == null ? stored(key) : pending;
    }

    private List<VersionedValue> primaryRead(int partition, String key) throws IOException {
        Buffered entry = current(new BufferKey(null, partition, key));
        return entry == null ? List.of() : entry.versions();
    }

    @Override public List<VersionedValue> read(int partition, String key) throws IOException {
        validate(partition, key);
        long start = System.nanoTime();
        try {
            return access(() -> {
                synchronized (stripe(partition, key)) {
                    List<VersionedValue> versions = new ArrayList<>(primaryRead(partition, key));
                    Map<BufferKey, Hint> hints = matchingHints(partition, key);
                    hints.values().forEach(hint -> versions.addAll(hint.versions()));
                    return List.copyOf(Versioning.reconcile(versions));
                }
            });
        } finally { metrics.record("storage", "read", System.nanoTime() - start); }
    }

    private Map<BufferKey, Hint> matchingHints(int partition, String key) throws IOException {
        Map<BufferKey, Hint> found = new HashMap<>();
        byte[] prefix = bytes(hintPrefix(partition, key));
        try (RocksIterator iterator = db.newIterator(families.get(HINTS))) {
            for (iterator.seek(prefix); iterator.isValid(); iterator.next()) {
                byte[] encodedKey = iterator.key();
                if (encodedKey.length < prefix.length || !Arrays.equals(encodedKey, 0, prefix.length, prefix, 0, prefix.length)) break;
                Hint hint = Json.read(iterator.value(), Hint.class);
                found.put(new BufferKey(hint.target(), partition, key), hint);
            }
            iterator.status();
        } catch (RocksDBException e) { throw new IOException("hint read failed", e); }
        buffer.forEach((bufferKey, pending) -> {
            if (bufferKey.target() != null && bufferKey.partition() == partition && bufferKey.key().equals(key))
                found.put(bufferKey, asHint(bufferKey, pending));
        });
        return found;
    }

    @Override public void write(int partition, String key, List<VersionedValue> versions, boolean durable) throws IOException {
        writeEntry(new BufferKey(null, partition, key), versions, durable, false);
    }

    @Override public void writeBackground(int partition, String key, List<VersionedValue> versions, boolean durable) throws IOException {
        writeEntry(new BufferKey(null, partition, key), versions, durable, true);
    }

    @Override public void writeHint(String target, int partition, String key, List<VersionedValue> versions, boolean durable) throws IOException {
        if (target == null || target.isBlank()) throw new IllegalArgumentException("hint target must not be blank");
        writeEntry(new BufferKey(target, partition, key), versions, durable, false);
    }

    private void writeEntry(BufferKey key, List<VersionedValue> versions, boolean durable, boolean background) throws IOException {
        validate(key.partition(), key.key());
        if (versions == null || versions.isEmpty()) throw new IllegalArgumentException("versions must not be empty");
        List<VersionedValue> incoming = List.copyOf(versions);
        long start = System.nanoTime();
        try {
            access(() -> {
                int index = stripeIndex(key.partition(), key.key());
                if (!durable) {
                    synchronized (stripes[index]) { buffer.put(key, merge(key, incoming)); }
                    metrics.increment("writes_buffered");
                    metrics.gauge("buffered", buffer.size());
                    return null;
                }
                ReentrantLock disk = diskStripes[index];
                disk.lock();
                try {
                    Buffered previousBuffered;
                    Buffered merged;
                    synchronized (stripes[index]) {
                        previousBuffered = buffer.get(key);
                        merged = merge(key, incoming);
                        // Visible to readers at once; the fsync below runs without the memory lock.
                        buffer.put(key, merged);
                    }
                    try {
                        persist(key, merged, true);
                    } catch (IOException | RuntimeException e) {
                        synchronized (stripes[index]) {
                            // Undo only if no later buffered write superseded this revision.
                            if (buffer.get(key) == merged) {
                                if (previousBuffered == null) buffer.remove(key); else buffer.put(key, previousBuffered);
                            }
                        }
                        throw e;
                    }
                    // Committed: drop the buffer copy unless a newer buffered revision replaced it.
                    buffer.remove(key, merged);
                    metrics.increment("writes_durable");
                    metrics.gauge("buffered", buffer.size());
                } finally { disk.unlock(); }
                return null;
            });
        } finally {
            // Background I/O keeps its own operation label so foreground storage SLIs stay foreground-only.
            String operation = durable ? (background ? "background_write" : "write") : (background ? "background_buffered_write" : "buffered_write");
            metrics.record(durable ? "storage" : "buffer", operation, System.nanoTime() - start);
        }
    }

    /** Caller holds the key's memory stripe. */
    private Buffered merge(BufferKey key, List<VersionedValue> incoming) throws IOException {
        Buffered previous = current(key);
        List<VersionedValue> combined = new ArrayList<>(incoming);
        if (previous != null) combined.addAll(previous.versions());
        return new Buffered(List.copyOf(Versioning.reconcile(combined)),
                previous == null ? System.currentTimeMillis() : previous.createdAt());
    }

    private static Hint asHint(BufferKey key, Buffered pending) {
        return new Hint(key.target(), key.partition(), key.key(), pending.versions(), pending.createdAt());
    }

    private void persist(BufferKey key, Buffered pending, boolean durable) throws IOException {
        putRaw(familyFor(key), diskKey(key), encode(key, pending), durable);
    }

    private ColumnFamilyHandle familyFor(BufferKey key) throws IOException {
        return key.target() == null ? primary(key.partition(), true) : families.get(HINTS);
    }

    private static byte[] diskKey(BufferKey key) { return key.target() == null ? bytes(key.key()) : hintKey(key); }

    private static byte[] encode(BufferKey key, Buffered pending) throws IOException {
        return key.target() == null ? Json.bytes(new StoredVersions(pending.versions())) : Json.bytes(asHint(key, pending));
    }

    @Override public Map<String, List<VersionedValue>> scan(int partition) throws IOException {
        validate(partition, "scan");
        return access(() -> {
            Map<String, List<VersionedValue>> result = new LinkedHashMap<>();
            ColumnFamilyHandle family = primary(partition, false);
            if (family != null) {
                try (RocksIterator iterator = db.newIterator(family)) {
                    for (iterator.seekToFirst(); iterator.isValid(); iterator.next())
                        result.put(text(iterator.key()), List.copyOf(Json.read(iterator.value(), StoredVersions.class).versions()));
                    iterator.status();
                } catch (RocksDBException e) { throw new IOException("partition scan failed", e); }
            }
            // Read again under each key lock: a concurrent flush cannot expose an old snapshot.
            buffer.keySet().stream().filter(key -> key.target() == null && key.partition() == partition)
                    .forEach(key -> result.putIfAbsent(key.key(), List.of()));
            for (String key : new ArrayList<>(result.keySet())) {
                synchronized (stripe(partition, key)) { result.put(key, List.copyOf(primaryRead(partition, key))); }
            }
            return Map.copyOf(result);
        });
    }

    @Override public List<Hint> hints() throws IOException {
        return access(() -> {
            Map<BufferKey, Hint> found = new HashMap<>();
            try (RocksIterator iterator = db.newIterator(families.get(HINTS))) {
                for (iterator.seekToFirst(); iterator.isValid(); iterator.next()) {
                    Hint hint = Json.read(iterator.value(), Hint.class);
                    found.put(new BufferKey(hint.target(), hint.partition(), hint.key()), hint);
                }
                iterator.status();
            } catch (RocksDBException e) { throw new IOException("hint scan failed", e); }
            buffer.keySet().stream().filter(key -> key.target() != null).forEach(key -> found.putIfAbsent(key, null));
            List<Hint> result = new ArrayList<>();
            for (BufferKey key : found.keySet()) {
                synchronized (stripe(key.partition(), key.key())) {
                    Buffered latest = current(key);
                    if (latest != null) result.add(asHint(key, latest));
                }
            }
            metrics.gauge("hints", result.size());
            return List.copyOf(result);
        });
    }

    private static boolean sameVersions(List<VersionedValue> left, List<VersionedValue> right) {
        return left.size() == right.size() && left.stream().allMatch(a -> right.stream().anyMatch(b ->
                Arrays.equals(a.value(), b.value()) && a.clock().entries().equals(b.clock().entries())
                        && a.timestamp() == b.timestamp() && a.writer().equals(b.writer())));
    }

    @Override public void deleteHint(Hint delivered) throws IOException {
        Objects.requireNonNull(delivered);
        validate(delivered.partition(), delivered.key());
        access(() -> {
            BufferKey key = new BufferKey(delivered.target(), delivered.partition(), delivered.key());
            int index = stripeIndex(key.partition(), key.key());
            ReentrantLock disk = diskStripes[index];
            disk.lock();
            try {
                Buffered latest;
                synchronized (stripes[index]) {
                    latest = current(key);
                    if (latest == null || latest.createdAt() != delivered.createdAt()
                            || !sameVersions(latest.versions(), delivered.versions())) return null;
                }
                try { db.delete(families.get(HINTS), sync, hintKey(key)); }
                catch (RocksDBException e) { throw new IOException("hint delete failed", e); }
                // A newer revision written meanwhile stays buffered and is redelivered later.
                buffer.remove(key, latest);
                metrics.gauge("buffered", buffer.size());
            } finally { disk.unlock(); }
            return null;
        });
    }

    @Override public void flush() throws IOException {
        access(() -> { flushBuffer(); return null; });
    }

    /**
     * Group commit of the whole buffer: one WAL batch appended while the touched disk stripes are
     * held (memory locks only per snapshot read), then a single fsync outside every lock. Entries
     * leave the buffer only after that fsync, and only if not superseded meanwhile.
     */
    private void flushBuffer() throws IOException {
        long start = System.nanoTime();
        var byStripe = new java.util.TreeMap<Integer, List<BufferKey>>();
        for (BufferKey key : buffer.keySet())
            byStripe.computeIfAbsent(stripeIndex(key.partition(), key.key()), i -> new ArrayList<>()).add(key);
        if (byStripe.isEmpty()) return;
        Map<BufferKey, Buffered> written = new HashMap<>();
        List<ReentrantLock> held = new ArrayList<>(byStripe.size());
        try {
            for (int index : byStripe.keySet()) { diskStripes[index].lock(); held.add(diskStripes[index]); }
            try (WriteBatch batch = new WriteBatch()) {
                for (var group : byStripe.entrySet()) {
                    synchronized (stripes[group.getKey()]) {
                        for (BufferKey key : group.getValue()) {
                            Buffered pending = buffer.get(key);
                            if (pending == null) continue;
                            batch.put(familyFor(key), diskKey(key), encode(key, pending));
                            written.put(key, pending);
                        }
                    }
                }
                if (!written.isEmpty()) db.write(async, batch);
            } catch (RocksDBException e) { throw new IOException("buffer flush failed", e); }
        } finally {
            for (int i = held.size() - 1; i >= 0; i--) held.get(i).unlock();
        }
        if (written.isEmpty()) return;
        // A synchronous write fsyncs the WAL through every earlier batch, including the one above.
        putRaw(families.get(METADATA), FLUSH_MARKER, ByteBuffer.allocate(Long.BYTES).putLong(System.currentTimeMillis()).array(), true);
        written.forEach(buffer::remove);
        metrics.gauge("buffered", buffer.size());
        metrics.record("storage", "background_write", System.nanoTime() - start);
    }

    @Override public long nextCounter(String key, long minimum) throws IOException {
        if (key == null || key.isBlank() || minimum < 0) throw new IllegalArgumentException("invalid counter allocation");
        return access(() -> {
            synchronized (counterLock) {
                if (minimum == Long.MAX_VALUE || nextCounter == Long.MAX_VALUE) throw new IOException("vector counter exhausted");
                long candidate = Math.max(nextCounter + 1, minimum + 1);
                if (candidate > reservedCounter) {
                    long reservation = candidate > Long.MAX_VALUE - COUNTER_BLOCK ? Long.MAX_VALUE : candidate + COUNTER_BLOCK;
                    putRaw(families.get(METADATA), COUNTER_KEY, ByteBuffer.allocate(Long.BYTES).putLong(reservation).array(), true);
                    reservedCounter = reservation;
                }
                nextCounter = candidate;
                return candidate;
            }
        });
    }

    @Override public byte[] getMetadata(String key) throws IOException {
        Objects.requireNonNull(key);
        return access(() -> getRaw(families.get(METADATA), bytes("user:" + key)));
    }

    @Override public void putMetadata(String key, byte[] value) throws IOException {
        Objects.requireNonNull(key);
        Objects.requireNonNull(value);
        byte[] copy = value.clone();
        access(() -> { putRaw(families.get(METADATA), bytes("user:" + key), copy, true); return null; });
    }

    @Override public int bufferedCount() { return buffer.size(); }

    @Override public void crash() throws IOException { shutdown(false); }
    @Override public void close() throws IOException { shutdown(true); }

    private void shutdown(boolean flush) throws IOException {
        lifecycle.writeLock().lock();
        try {
            if (closed) return;
            try {
                if (flush) flushBuffer();
                else metrics.add("buffered_entries_lost", buffer.size());
            } finally {
                closed = true;
                buffer.clear();
                families.values().forEach(ColumnFamilyHandle::close);
                db.close();
                sync.close();
                async.close();
                options.close();
                familyOptions.close();
                cache.close();
            }
        } finally { lifecycle.writeLock().unlock(); }
    }
}
