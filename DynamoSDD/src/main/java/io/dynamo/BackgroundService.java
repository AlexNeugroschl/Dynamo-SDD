package io.dynamo;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/** Bounded maintenance slices; foreground storage p99 controls admission. */
public final class BackgroundService {
    private record Offer(int partition,String source) { }
    private static final long HINT_SLICE_NANOS=Duration.ofMillis(60).toNanos();
    private final NodeConfig config;
    private final Store store;
    private final ClusterService cluster;
    private final PeerClient peers;
    private final Metrics metrics;
    private final LinkedHashMap<String,Offer> offers=new LinkedHashMap<>();
    private final Map<Integer,Long> observedDivergence=new HashMap<>();
    private int cursor;
    private long pass;
    private final AtomicBoolean ticking=new AtomicBoolean();

    public BackgroundService(NodeConfig config,Store store,ClusterService cluster,PeerClient peers,Metrics metrics) throws IOException {
        this.config=config; this.store=store; this.cluster=cluster; this.peers=peers; this.metrics=metrics;
        byte[] persisted=store.getMetadata("transfer-offers");
        if(persisted!=null) {
            var node=Json.tree(persisted);
            var fields=node.fields();
            while(fields.hasNext()) { var field=fields.next(); offers.put(field.getKey(),Json.MAPPER.treeToValue(field.getValue(),Offer.class)); }
        }
    }

    private boolean admitted() {
        if(metrics.foregroundP99Millis()>50) {
            metrics.increment("background_throttled"); return false;
        }
        return true;
    }
    /** A bounded hint-delivery slice plus one partition/peer comparison per tick; errors never terminate scheduling. */
    public void tick() {
        if(!ticking.compareAndSet(false,true)) return;
        long started=System.nanoTime();
        try { doTick(); } finally {
            metrics.gauge("background_duration_seconds",(System.nanoTime()-started)/1_000_000_000.);
            ticking.set(false);
        }
    }
    private void doTick() {
        if(!admitted()) return;
        long deadline=System.nanoTime()+Duration.ofMillis(Math.min(config.requestTimeoutMs(),500)).toNanos();
        try {
            var hints=store.hints(); metrics.gauge("hints",hints.size());
            // Bounded time slice (not a fixed count) so a recovered node drains a backlog in seconds,
            // re-checking foreground admission before every delivery.
            long sliceEnd=Math.min(deadline,System.nanoTime()+HINT_SLICE_NANOS);
            int remaining=hints.size();
            for(var hint:hints) {
                if(System.nanoTime()>=sliceEnd || !admitted()) break;
                var target=cluster.active().stream().filter(n -> n.id().equals(hint.target())).findFirst().orElse(null);
                // Explicit removal changes the intended placement; salvage retained hints into a current owner.
                if(target==null && !cluster.active().isEmpty()) target=cluster.ring().owners(hint.partition(),config.n()).getFirst();
                if(target==null || (!target.id().equals(config.id()) && !peers.isAvailable(target))) continue;
                try {
                    if(target.id().equals(config.id())) store.writeBackground(hint.partition(),hint.key(),hint.versions(),true);
                    else await(peers.post(target,"/internal/write",Map.of("key",hint.key(),"versions",hint.versions(),
                                "durable",true,"background",true),deadline),deadline);
                    store.deleteHint(hint);
                    metrics.gauge("hints",--remaining);
                    metrics.increment("hint_delivered");
                    metrics.gauge("hint_delivery_lag_seconds",Math.max(0,System.currentTimeMillis()-hint.createdAt())/1000.);
                } catch(Exception e) { metrics.increment("hint_delivery_errors"); break; }
            }
            if(System.nanoTime()>=deadline || !admitted() || cluster.active().isEmpty()) return;
            int partition=cursor;
            cursor=(cursor+1)%config.partitions();
            if(cursor==0) pass++;
            var local=store.scan(partition);
            var owners=cluster.ring().owners(partition,config.n());
            boolean owner=owners.stream().anyMatch(n -> n.id().equals(config.id()));
            if(!owner && local.isEmpty()) return;
            var targets=owners.stream().filter(n -> !n.id().equals(config.id())).toList();
            if(targets.isEmpty()) return;
            var target=targets.get((int)(pass%targets.size()));
            if(!peers.isAvailable(target)) return;
            repair(partition,target,local,deadline);
            metrics.increment("background_ticks");
        } catch(Exception e) { metrics.increment("background_errors"); }
    }

    private void repair(int partition,NodeAddress target,Map<String,List<VersionedValue>> initial,long deadline) throws Exception {
        var tree=new MerkleTree(initial);
        var paths=new ArrayDeque<String>(); paths.add("");
        long divergentKeys=0;
        while(!paths.isEmpty() && System.nanoTime()<deadline && admitted()) {
            String path=paths.removeFirst();
            var remote=await(peers.post(target,"/internal/merkle",Map.of("partition",partition,"path",path),deadline),deadline);
            if(tree.hash(path).equals(remote.path("hash").asText())) {
                if(path.isEmpty()) divergence(partition,0);
                continue;
            }
            if(path.length()<MerkleTree.DEPTH) { paths.add(path+"0"); paths.add(path+"1"); continue; }
            int bucket=Integer.parseInt(path,2);
            var response=await(peers.post(target,"/internal/scan",Map.of("partition",partition,"bucket",bucket),deadline),deadline);
            var theirs=parseEntries(response.path("entries"),partition);
            // Re-read the local bucket so foreground writes since the root snapshot are preserved.
            var ours=new MerkleTree(store.scan(partition)).entries(bucket);
            var keys=new TreeSet<>(ours.keySet()); keys.addAll(theirs.keySet());
            var toRemote=new LinkedHashMap<String,List<VersionedValue>>();
            for(String key:keys) {
                var local=ours.getOrDefault(key,List.of()); var other=theirs.getOrDefault(key,List.of());
                var union=new ArrayList<>(local); union.addAll(other);
                var merged=Versioning.reconcile(union);
                if(!local.equals(merged)) store.writeBackground(partition,key,merged,true);
                if(!other.equals(merged)) toRemote.put(key,merged);
                if(!local.equals(other)) { metrics.increment("repair_keys"); divergentKeys++; }
            }
            divergence(partition,divergentKeys);
            if(!toRemote.isEmpty()) sendConfirmed(partition,target,toRemote,deadline);
            metrics.increment("repair_buckets");
        }
    }
    private void divergence(int partition,long actualKeys) {
        observedDivergence.put(partition,actualKeys);
        metrics.gauge("out_of_sync",observedDivergence.values().stream().mapToLong(Long::longValue).sum());
    }

    /** Offers identify the source, destination, fixed range and exact membership revision. */
    private void sendConfirmed(int partition,NodeAddress target,Map<String,List<VersionedValue>> entries,long deadline) throws Exception {
        String token=config.id()+":"+target.id()+":"+partition+":"+cluster.revision();
        var response=await(peers.post(target,"/internal/offer",Map.of("partition",partition,"source",config.id(),"token",token),deadline),deadline);
        if(!response.path("confirmed").asBoolean() || !token.equals(response.path("token").asText()))
            throw new IOException("Partition offer was not confirmed");
        // One key per batch bounds transfers independently of the number of keys in a bucket.
        for(var entry:entries.entrySet()) {
            if(System.nanoTime()>=deadline || !admitted()) return;
            var payload=Map.of("partition",partition,"token",token,"entries",Map.of(entry.getKey(),entry.getValue()));
            var ack=await(peers.post(target,"/internal/transfer",payload,deadline),deadline);
            if(!ack.path("accepted").asBoolean()) throw new IOException("Partition transfer was not acknowledged");
            metrics.increment("partition_transfers");
        }
        // Retain donor copies: an eventually convergent membership view is not a safe deletion fence.
    }

    public Object merkle(JsonNode request) throws IOException {
        requireAdmission();
        int partition=partition(request); String path=request.path("path").asText("");
        var tree=new MerkleTree(store.scan(partition));
        boolean leaf=path.length()==MerkleTree.DEPTH;
        return Map.of("partition",partition,"path",path,"hash",tree.hash(path),"leaf",leaf,
                "left",leaf ? "" : tree.hash(path+"0"),"right",leaf ? "" : tree.hash(path+"1"));
    }
    public Object scan(JsonNode request) throws IOException {
        requireAdmission();
        int partition=partition(request);
        if(!request.path("bucket").isInt()) throw new IllegalArgumentException("Expected Merkle bucket");
        int bucket=request.path("bucket").asInt();
        return Map.of("partition",partition,"bucket",bucket,"entries",new MerkleTree(store.scan(partition)).entries(bucket));
    }
    public synchronized Object offer(JsonNode request) throws IOException {
        requireAdmission();
        int partition=partition(request); String token=request.path("token").asText(); String source=request.path("source").asText();
        if(token.isBlank() || token.length()>1024 || source.isBlank()) throw new IllegalArgumentException("Invalid partition offer");
        var offer=new Offer(partition,source);
        var existing=offers.get(token);
        if(existing!=null && !existing.equals(offer)) throw new IllegalArgumentException("Conflicting partition token");
        if(existing==null) {
            var next=new LinkedHashMap<>(offers); next.put(token,offer);
            while(next.size()>1024) next.remove(next.keySet().iterator().next());
            store.putMetadata("transfer-offers",Json.bytes(next));
            offers.clear(); offers.putAll(next);
        }
        metrics.increment("partition_offers");
        return Map.of("confirmed",true,"token",token);
    }
    public synchronized Object transfer(JsonNode request) throws IOException {
        requireAdmission();
        int partition=partition(request); String token=request.path("token").asText();
        var offer=offers.get(token);
        if(offer==null || offer.partition!=partition) throw new IllegalArgumentException("Partition transfer requires confirmed offer");
        var entries=parseEntries(request.path("entries"),partition);
        if(entries.size()>64) throw new IllegalArgumentException("Partition transfer batch exceeds 64 keys");
        for(var entry:entries.entrySet()) store.writeBackground(partition,entry.getKey(),entry.getValue(),true);
        metrics.add("partition_imported_keys",entries.size());
        return Map.of("accepted",true,"token",token,"count",entries.size());
    }
    private Map<String,List<VersionedValue>> parseEntries(JsonNode json,int partition) throws IOException {
        if(!json.isObject()) throw new IllegalArgumentException("Expected key-version entries");
        var result=new LinkedHashMap<String,List<VersionedValue>>();
        var fields=json.fields();
        while(fields.hasNext()) {
            var field=fields.next();
            if(field.getKey().getBytes(StandardCharsets.UTF_8).length>8192
                    || cluster.ring().partition(field.getKey())!=partition || !field.getValue().isArray())
                throw new IllegalArgumentException("Invalid transferred partition/key");
            var values=new ArrayList<VersionedValue>();
            for(var value:field.getValue()) values.add(Json.MAPPER.treeToValue(value,VersionedValue.class));
            if(values.isEmpty()) throw new IllegalArgumentException("Transferred key requires versions");
            result.put(field.getKey(),Versioning.reconcile(values));
        }
        return result;
    }
    private int partition(JsonNode request) {
        if(!request.path("partition").isInt()) throw new IllegalArgumentException("Expected partition integer");
        int partition=request.path("partition").asInt();
        if(partition<0 || partition>=config.partitions()) throw new IllegalArgumentException("Invalid partition");
        return partition;
    }
    private void requireAdmission() throws IOException {
        if(!admitted()) throw new IOException("Background maintenance throttled by foreground storage latency");
    }
    private static JsonNode await(CompletableFuture<JsonNode> future,long deadline) throws Exception {
        long remaining=deadline-System.nanoTime();
        if(remaining<=0) throw new IOException("Background time slice exhausted");
        return future.get(remaining,TimeUnit.NANOSECONDS);
    }
}
