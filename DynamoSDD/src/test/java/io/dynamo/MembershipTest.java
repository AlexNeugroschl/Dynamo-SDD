package io.dynamo;

import static org.junit.jupiter.api.Assertions.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class MembershipTest {
    @TempDir Path directory;
    private static VersionedValue value(String payload, String writer) {
        return new VersionedValue(payload.getBytes(StandardCharsets.UTF_8),
                VectorClock.empty().increment(writer, 1, 1, 10), 1, writer);
    }

    @Test void placementIsDeterministicAcrossMembershipInputOrderAndSizes() {
        var a = new NodeAddress("a", "http://localhost:1");
        var b = new NodeAddress("b", "http://localhost:2");
        var c = new NodeAddress("c", "http://localhost:3");
        assertEquals(new Ring(16, List.of(a,b,c)).assignments(), new Ring(16, List.of(c,a,b)).assignments());
        for (var nodes : List.of(List.of(a), List.of(a,b), List.of(a,b,c))) {
            var ring = new Ring(16, nodes);
            var counts = new HashMap<String,Integer>();
            ring.assignments().values().forEach(id -> counts.merge(id,1,Integer::sum));
            assertTrue(Collections.max(counts.values()) - Collections.min(counts.values()) <= 1);
            for (int p = 0; p < 16; p++) assertEquals(nodes.size(), ring.owners(p, 3).size());
        }
    }

    @Test void merkleCanonicalizesMapOrderVersionOrderAndIncludesCausalMetadata() {
        var one = value("payload", "a");
        var two = value("payload", "b");
        var map1 = new LinkedHashMap<String,List<VersionedValue>>();
        map1.put("a",List.of(one,two)); map1.put("b",List.of(one));
        var map2 = new LinkedHashMap<String,List<VersionedValue>>();
        map2.put("b",List.of(one)); map2.put("a",List.of(two,one));
        assertEquals(new MerkleTree(map1).root(), new MerkleTree(map2).root());
        assertNotEquals(new MerkleTree(Map.of("k",List.of(one))).root(),
                new MerkleTree(Map.of("k",List.of(two))).root());
        assertNotEquals(new MerkleTree(Map.of()).root(), new MerkleTree(map1).root());
    }

    @Test void differentKeyChangesOnlyItsMerkleBranchAndSnapshotsAreImmutable() {
        var original = new HashMap<String,List<VersionedValue>>();
        original.put("key",List.of(value("one","a")));
        var first = new MerkleTree(original);
        original.put("key",List.of(value("two","a")));
        var second = new MerkleTree(original);
        int bucket = MerkleTree.bucket("key");
        String path = String.format("%" + MerkleTree.DEPTH + "s", Integer.toBinaryString(bucket)).replace(' ', '0');
        assertNotEquals(first.hash(path), second.hash(path));
        assertEquals(first.hash(path.substring(0,3) + (path.endsWith("0") ? "1" : "0")),
                second.hash(path.substring(0,3) + (path.endsWith("0") ? "1" : "0")));
        assertEquals("one",new String(first.entries(bucket).get("key").getFirst().value(),StandardCharsets.UTF_8));
        assertThrows(UnsupportedOperationException.class, () -> first.entries(bucket).clear());
        assertThrows(IllegalArgumentException.class, () -> first.hash("2"));
    }

    @Test void membershipReplayDeduplicatesIgnoresOlderRejoinAndPersistsTombstones() throws Exception {
        var a=new NodeAddress("a","http://localhost:"+ClusterTest.port());
        var b=new NodeAddress("b","http://localhost:"+ClusterTest.port());
        var c=new NodeAddress("c","http://localhost:"+ClusterTest.port());
        var cfg=ClusterTest.config(directory,a,List.of(a,b,c),3,2,2,false,"ANY_W");
        var remove=new ClusterService.Event("remove-b",b,"REMOVE",4,"a");
        var olderJoin=new ClusterService.Event("older-join-b",b,"JOIN",3,"c");
        String revision;
        try(var node=new DynamoNode(cfg)) {
            node.cluster().merge(Json.MAPPER.valueToTree(List.of(remove,olderJoin)));
            revision=node.cluster().revision();
            node.cluster().merge(Json.MAPPER.valueToTree(List.of(olderJoin,remove)));
            assertEquals(revision,node.cluster().revision());
            assertEquals(List.of(a,c),node.cluster().active());
            assertThrows(IllegalArgumentException.class,() -> node.cluster().remove("missing"));
        }
        try(var restarted=new DynamoNode(cfg)) {
            assertEquals(revision,restarted.cluster().revision());
            assertEquals(List.of(a,c),restarted.cluster().active());
        }
    }
}
