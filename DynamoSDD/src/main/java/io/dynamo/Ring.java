package io.dynamo;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.*;

/** Strategy 3: fixed equal ranges, balanced contiguous token blocks, distinct hosts clockwise. */
public final class Ring {
    private final int partitions;
    private final List<NodeAddress> nodes;
    private final List<NodeAddress> partitionOwners;
    private final Map<Integer,String> assignments;

    public Ring(int partitions, List<NodeAddress> nodes) {
        if (partitions < 1 || (partitions & (partitions - 1)) != 0)
            throw new IllegalArgumentException("Partition count must be a power of two");
        if (nodes == null || nodes.isEmpty() || nodes.size() > partitions)
            throw new IllegalArgumentException("Ring requires 1..Q nodes");
        this.partitions = partitions;
        this.nodes = nodes.stream().sorted(Comparator.comparing(NodeAddress::id)).toList();
        if (this.nodes.stream().map(NodeAddress::id).distinct().count() != this.nodes.size())
            throw new IllegalArgumentException("Duplicate physical node IDs");
        var allocated = new ArrayList<NodeAddress>();
        var map = new LinkedHashMap<Integer,String>();
        for (int i = 0; i < this.nodes.size(); i++) {
            int count = partitions / this.nodes.size() + (i < partitions % this.nodes.size() ? 1 : 0);
            for (int j = 0; j < count; j++) {
                map.put(allocated.size(), this.nodes.get(i).id());
                allocated.add(this.nodes.get(i));
            }
        }
        partitionOwners = List.copyOf(allocated);
        assignments = Collections.unmodifiableMap(map);
    }

    public int partition(String key) {
        if (key == null || key.isBlank()) throw new IllegalArgumentException("Key must not be blank");
        try {
            // Hashing provides deterministic placement; it is not an authentication mechanism.
            byte[] digest = MessageDigest.getInstance("MD5").digest(key.getBytes(StandardCharsets.UTF_8));
            return new BigInteger(1, digest).multiply(BigInteger.valueOf(partitions)).shiftRight(128).intValue();
        } catch (NoSuchAlgorithmException e) { throw new IllegalStateException(e); }
    }
    public List<NodeAddress> preferenceList(String key) { return owners(partition(key), nodes.size()); }
    public List<NodeAddress> owners(int partition, int n) {
        if (partition < 0 || partition >= partitions || n < 0) throw new IllegalArgumentException("Invalid partition/replicas");
        var result = new LinkedHashMap<String,NodeAddress>();
        for (int i = 0; i < partitions && result.size() < Math.min(n, nodes.size()); i++) {
            var owner = partitionOwners.get((partition + i) % partitions);
            result.putIfAbsent(owner.id(), owner);
        }
        return List.copyOf(result.values());
    }
    public Map<Integer,String> assignments() { return assignments; }
}
