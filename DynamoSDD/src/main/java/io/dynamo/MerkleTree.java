package io.dynamo;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.*;

/** Fixed-shape content comparison tree; snapshots include complete causal metadata. */
public final class MerkleTree {
    public static final int DEPTH = 4;
    private static final int LEAVES = 1 << DEPTH;
    private final List<Map<String,List<VersionedValue>>> buckets;
    private final byte[][] hashes = new byte[2 * LEAVES][];

    public MerkleTree(Map<String,List<VersionedValue>> snapshot) {
        var mutable = new ArrayList<TreeMap<String,List<VersionedValue>>>();
        for (int i = 0; i < LEAVES; i++) mutable.add(new TreeMap<>());
        snapshot.forEach((key, versions) -> mutable.get(bucket(key)).put(key, List.copyOf(versions)));
        var immutable = new ArrayList<Map<String,List<VersionedValue>>>();
        for (int i = 0; i < LEAVES; i++) {
            immutable.add(Collections.unmodifiableMap(mutable.get(i)));
            hashes[LEAVES + i] = digest(encodeBucket(mutable.get(i)));
        }
        buckets = List.copyOf(immutable);
        for (int i = LEAVES - 1; i > 0; i--) {
            byte[] joined = new byte[64];
            System.arraycopy(hashes[i * 2],0,joined,0,32);
            System.arraycopy(hashes[i * 2 + 1],0,joined,32,32);
            hashes[i] = digest(joined);
        }
    }
    public String root() { return hash(""); }
    public String hash(String path) {
        if (path == null || path.length() > DEPTH || !path.matches("[01]*"))
            throw new IllegalArgumentException("Invalid Merkle path");
        int index = 1;
        for (char bit : path.toCharArray()) index = index * 2 + (bit - '0');
        return HexFormat.of().formatHex(hashes[index]);
    }
    public static int bucket(String key) {
        return (digest(key.getBytes(StandardCharsets.UTF_8))[0] & 0xff) >>> (8 - DEPTH);
    }
    public Map<String,List<VersionedValue>> entries(int bucket) {
        if (bucket < 0 || bucket >= LEAVES) throw new IllegalArgumentException("Invalid Merkle bucket");
        return buckets.get(bucket);
    }
    private static byte[] encodeBucket(Map<String,List<VersionedValue>> map) {
        try {
            var bytes = new ByteArrayOutputStream();
            var out = new DataOutputStream(bytes);
            out.writeInt(map.size());
            for (var entry : map.entrySet()) {
                writeBytes(out,entry.getKey().getBytes(StandardCharsets.UTF_8));
                var versions = entry.getValue().stream().map(MerkleTree::encodeVersion)
                        .sorted(Arrays::compareUnsigned).toList();
                out.writeInt(versions.size());
                for (byte[] version : versions) writeBytes(out,version);
            }
            return bytes.toByteArray();
        } catch (IOException e) { throw new UncheckedIOException(e); }
    }
    private static byte[] encodeVersion(VersionedValue version) {
        try {
            var bytes = new ByteArrayOutputStream();
            var out = new DataOutputStream(bytes);
            writeBytes(out,version.value());
            out.writeInt(version.clock().entries().size());
            for (var entry : version.clock().entries().entrySet()) {
                writeBytes(out,entry.getKey().getBytes(StandardCharsets.UTF_8));
                out.writeLong(entry.getValue().counter()); out.writeLong(entry.getValue().timestamp());
            }
            out.writeLong(version.timestamp()); writeBytes(out,version.writer().getBytes(StandardCharsets.UTF_8));
            return bytes.toByteArray();
        } catch (IOException e) { throw new UncheckedIOException(e); }
    }
    private static void writeBytes(DataOutputStream out, byte[] bytes) throws IOException {
        out.writeInt(bytes.length); out.write(bytes);
    }
    private static byte[] digest(byte[] bytes) {
        try { return MessageDigest.getInstance("SHA-256").digest(bytes); }
        catch (NoSuchAlgorithmException e) { throw new IllegalStateException(e); }
    }
}
