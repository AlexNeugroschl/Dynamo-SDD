package io.dynamo;

import static org.junit.jupiter.api.Assertions.*;
import static io.dynamo.ClusterTest.*;
import java.nio.file.Path;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class RecoveryTest {
    @TempDir Path directory;
    private static VersionedValue value(String writer) {
        return new VersionedValue(new byte[]{42}, VectorClock.empty().increment(writer,1,1,10),1,writer);
    }

    @Test void recoveredPrimaryReceivesHintDurablyAndHintIsDeletedAfterAck() throws Exception {
        var a = new NodeAddress("a","http://localhost:" + port());
        var b = new NodeAddress("b","http://localhost:" + port());
        var addresses = List.of(a,b);
        var ac = config(directory,a,addresses,2,1,1,true,"REQUIRE_DURABLE_IN_W");
        var bc = config(directory,b,addresses,2,1,1,true,"REQUIRE_DURABLE_IN_W");
        try (var donor = new DynamoNode(ac)) {
            donor.start();
            String key="hint-recovery"; int p = donor.cluster().ring().partition(key);
            donor.store().writeHint(b.id(),p,key,List.of(value("a")),true);
            donor.background().tick();
            assertEquals(1,donor.store().hints().size(),"failed delivery must preserve hint");
            try (var recovered = new DynamoNode(bc)) {
                recovered.start();
                await(() -> { try { return !recovered.store().scan(p).getOrDefault(key,List.of()).isEmpty()
                        && donor.store().hints().isEmpty(); } catch (Exception e) { return false; } });
            }
            try (var restarted = new DynamoNode(bc)) {
                assertEquals(List.of(value("a")),restarted.store().scan(p).get(key));
            }
        }
    }

    @Test void merkleRecoversLostHintFromSurvivingReplicaWithoutClientRead() throws Exception {
        var addresses = new ArrayList<NodeAddress>();
        for(int i=0;i<4;i++) addresses.add(new NodeAddress("n"+i,"http://localhost:"+port()));
        var nodes = new ArrayList<DynamoNode>();
        try {
            for(var address:addresses) {
                // The substitute cannot deliver its hint before the injected permanent stop.
                var node=new DynamoNode(config(directory,address,addresses,3,2,2,!address.id().equals("n3"),"REQUIRE_DURABLE_IN_W"));
                node.start(); nodes.add(node);
            }
            var ring=nodes.getFirst().cluster().ring();
            String selected="";
            for(int i=0;i<1000;i++) {
                String candidate="lost-hint-"+i;
                if(ring.preferenceList(candidate).getFirst().id().equals("n0")) { selected=candidate; break; }
            }
            assertFalse(selected.isEmpty());
            final String key=selected; int p=ring.partition(key);
            nodes.getFirst().store().write(p,key,List.of(value("survivor")),true);
            var holder=nodes.get(3);
            holder.store().writeHint("n1",p,key,List.of(value("survivor")),true);
            assertEquals(1,holder.store().hints().size());
            holder.close(); // The persisted hint remains unavailable for the rest of the test.
            await(() -> { try { return nodes.get(1).store().scan(p).containsKey(key)
                    && nodes.get(2).store().scan(p).containsKey(key); } catch(Exception e) { return false; } });
            assertEquals(List.of(value("survivor")),nodes.getFirst().store().scan(p).get(key),"repair retains surviving source");
            assertEquals(List.of(value("survivor")),nodes.get(1).store().scan(p).get(key));
            assertTrue(nodes.subList(0,3).stream().flatMap(node -> node.metrics().collect().stream())
                    .anyMatch(metric -> metric.getName().contains("repair")));
        } finally { nodes.forEach(DynamoNode::close); }
    }

    @Test void interruptedTransferRetainsDonorAndConfirmedOfferReplaysAfterReceiverRestart() throws Exception {
        var a=new NodeAddress("a","http://localhost:"+port());
        var b=new NodeAddress("b","http://localhost:"+port());
        var addresses=List.of(a,b);
        var bc=config(directory,b,addresses,2,1,1,false,"REQUIRE_DURABLE_IN_W");
        try(var donor=new DynamoNode(config(directory,a,addresses,2,1,1,false,"REQUIRE_DURABLE_IN_W"))) {
            donor.start(); String key="interrupted-transfer"; int p=donor.cluster().ring().partition(key);
            var versions=List.of(value("donor")); donor.store().write(p,key,versions,true);
            var payload=Map.of("partition",p,"token","interrupted-revision","entries",Map.of(key,versions));
            try(var receiver=new DynamoNode(bc)) {
                receiver.start();
                assertEquals(200,request(b.url()+"/internal/offer","POST",Map.of("partition",p,"source","a","token","interrupted-revision")).statusCode());
                receiver.metrics().foregroundStorage(60_000_000);
                assertEquals(503,request(b.url()+"/internal/transfer","POST",payload).statusCode(),"receiver admission interrupts transfer after confirmation");
                assertFalse(receiver.store().scan(p).containsKey(key));
                assertEquals(versions,donor.store().scan(p).get(key),"failed transfer must retain the last source");
            }
            try(var receiver=new DynamoNode(bc)) {
                receiver.start();
                // Confirmation is durable and the identical transfer safely retries after restart.
                assertEquals(200,request(b.url()+"/internal/transfer","POST",payload).statusCode());
                assertEquals(200,request(b.url()+"/internal/transfer","POST",payload).statusCode());
                assertEquals(versions,receiver.store().scan(p).get(key));
                assertEquals(versions,donor.store().scan(p).get(key));
            }
        }
    }

    @Test void joinGossipsTransfersDataRemoveConvergesAndHistorySurvivesRestart() throws Exception {
        var a=new NodeAddress("a","http://localhost:"+port());
        var b=new NodeAddress("b","http://localhost:"+port());
        var initial=List.of(a,b);
        var c=new NodeAddress("c","http://localhost:"+port());
        var cc = new NodeConfig(c.id(),c.url(),directory.resolve(c.id()),List.of(),List.of(a.url()),16,
                2,1,1,-1,2000,99,100,true,"REQUIRE_DURABLE_IN_W","SEMANTIC","http://localhost:3000");
        try(var one=new DynamoNode(config(directory,a,initial,2,1,1,true,"REQUIRE_DURABLE_IN_W"));
            var two=new DynamoNode(config(directory,b,initial,2,1,1,true,"REQUIRE_DURABLE_IN_W"))) {
            one.start(); two.start();
            for(int p=0;p<16;p++) {
                String key="partition-"+p;
                int partition=one.cluster().ring().partition(key);
                one.store().write(partition,key,List.of(value("a")),true);
                two.store().write(partition,key,List.of(value("a")),true);
            }
            try(var three=new DynamoNode(cc)) {
                three.start();
                await(() -> one.cluster().active().size()==3 && two.cluster().active().size()==3 && three.cluster().active().size()==3);
                assertEquals(one.cluster().ring().assignments(),three.cluster().ring().assignments());
                await(() -> { try {
                    for(int p=0;p<16;p++) {
                        String key="partition-"+p; int partition=three.cluster().ring().partition(key);
                        if(three.cluster().ring().owners(partition,2).stream().anyMatch(n -> n.id().equals("c"))
                            && !three.store().scan(partition).containsKey(key)) return false;
                    }
                    return true;
                } catch(Exception e) { return false; } });
                assertEquals(200,request(a.url()+"/admin/remove","POST",Map.of("id","b")).statusCode());
                await(() -> three.cluster().active().size()==2 && two.cluster().active().size()==2);
                assertEquals(400,request(a.url()+"/admin/remove","POST",Map.of("id","unknown")).statusCode());
            }
            try(var restarted=new DynamoNode(cc)) {
                assertEquals(2,restarted.cluster().active().size());
                assertFalse(restarted.cluster().active().stream().anyMatch(n -> n.id().equals("b")));
            }
        }
    }

    @Test void transferRequiresOfferIsIdempotentAndAdmissionThrottles() throws Exception {
        var self=new NodeAddress("a","http://localhost:"+port());
        try(var node=new DynamoNode(config(directory,self,List.of(self),1,1,1,false,"REQUIRE_DURABLE_IN_W"))) {
            node.start(); String key="transfer"; int p=node.cluster().ring().partition(key);
            var data=Map.of("partition",p,"token","revision-1","entries",Map.of(key,List.of(value("source"))));
            assertEquals(400,request(self.url()+"/internal/transfer","POST",data).statusCode());
            assertEquals(200,request(self.url()+"/internal/offer","POST",Map.of("partition",p,"source","source","token","revision-1")).statusCode());
            assertEquals(200,request(self.url()+"/internal/transfer","POST",data).statusCode());
            assertEquals(200,request(self.url()+"/internal/transfer","POST",data).statusCode());
            assertEquals(1,node.store().scan(p).get(key).size());
            node.metrics().foregroundStorage(60_000_000);
            node.background().tick();
            assertTrue(node.metrics().collect().stream().anyMatch(m -> m.getName().equals("dynamo_background_throttled")));
            assertEquals(400,request(self.url()+"/admin/remove","POST",Map.of("id","a")).statusCode());
        }
    }

    @Test void joiningBeforeSeedStartsRetriesDiscoveryAndRemovedIdentityStaysRemoved() throws Exception {
        var seed=new NodeAddress("seed","http://localhost:"+port());
        var joining=new NodeAddress("joining","http://localhost:"+port());
        var jc = new NodeConfig(joining.id(),joining.url(),directory.resolve("joining"),List.of(),List.of(seed.url()),16,
                1,1,1,-1,2000,99,100,true,"REQUIRE_DURABLE_IN_W","SEMANTIC","http://localhost:3000");
        try(var newcomer=new DynamoNode(jc)) {
            newcomer.start();
            assertFalse(newcomer.cluster().isMember(),"unreachable seeds cannot create an isolated ring");
            try(var seedNode=new DynamoNode(config(directory,seed,List.of(seed),1,1,1,true,"REQUIRE_DURABLE_IN_W"))) {
                seedNode.start();
                await(() -> newcomer.cluster().isMember() && seedNode.cluster().active().size()==2);
                seedNode.cluster().remove(joining.id());
                await(() -> !newcomer.cluster().isMember());
            }
        }
        // A fresh disk does not erase the cluster's administrative REMOVE tombstone.
        var fresh = new NodeConfig(joining.id(),joining.url(),directory.resolve("fresh-joining"),List.of(),List.of(seed.url()),16,
                1,1,1,-1,2000,99,100,true,"REQUIRE_DURABLE_IN_W","SEMANTIC","http://localhost:3000");
        try(var seedNode=new DynamoNode(config(directory,seed,List.of(seed),1,1,1,true,"REQUIRE_DURABLE_IN_W"));
            var removed=new DynamoNode(fresh)) {
            seedNode.start(); removed.start();
            await(() -> ((List<?>)removed.cluster().state().get("events")).size()>=3);
            assertFalse(removed.cluster().isMember());
            assertEquals(1,seedNode.cluster().active().size());
        }
    }
}
