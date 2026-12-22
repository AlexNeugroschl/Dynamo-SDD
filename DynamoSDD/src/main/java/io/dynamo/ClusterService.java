package io.dynamo;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.*;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ThreadLocalRandom;

/** Durable explicit membership; reachability is strictly local and never changes ownership. */
public final class ClusterService {
    public record Event(String id, NodeAddress node, String action, long timestamp, String origin) {
        public Event {
            if (id == null || id.isBlank() || node == null || !List.of("JOIN","REMOVE").contains(action)
                    || timestamp <= 0 || origin == null || origin.isBlank())
                throw new IllegalArgumentException("Invalid membership event");
        }
    }
    private record Snapshot(List<Event> events, List<NodeAddress> active, Ring ring, String revision) { }
    private static final Comparator<Event> EVENT_ORDER = Comparator.comparingLong(Event::timestamp)
            .thenComparing(Event::origin).thenComparing(Event::id);
    private final NodeConfig config;
    private final Store store;
    private final PeerClient peers;
    private final Metrics metrics;
    private volatile Snapshot snapshot;

    public ClusterService(NodeConfig config, Store store, PeerClient peers, Metrics metrics) throws IOException {
        this.config=config; this.store=store; this.peers=peers; this.metrics=metrics;
        byte[] persisted=store.getMetadata("membership");
        var initial=new ArrayList<Event>();
        if(persisted!=null) {
            for(var event:Json.tree(persisted)) initial.add(Json.MAPPER.treeToValue(event,Event.class));
        } else {
            for(var node:config.nodes()) initial.add(new Event("bootstrap:"+node.id(),node,"JOIN",1,"bootstrap"));
        }
        snapshot=build(initial);
        if(persisted==null && !initial.isEmpty()) store.putMetadata("membership",Json.bytes(snapshot.events));
    }

    public Ring ring() {
        Ring current=snapshot.ring;
        if(current==null) throw new IllegalStateException("Membership bootstrap is incomplete");
        return current;
    }
    public List<NodeAddress> active() { return snapshot.active; }
    public String revision() { return snapshot.revision; }
    public boolean isMember() { return snapshot.active.stream().anyMatch(n -> n.id().equals(config.id())); }
    public Map<String,Object> state() {
        var current=snapshot;
        return Map.of("node",config.id(),"active",current.active,"events",current.events,
                "assignments",current.ring==null ? Map.of() : current.ring.assignments(),
                "localFailures",peers.failures(),"revision",current.revision,"partitions",config.partitions());
    }

    /** Persist the complete new history before publishing its derived routing snapshot. */
    public synchronized Map<String,Object> merge(JsonNode events) throws IOException {
        if(events.isObject()) events=events.path("events");
        if(!events.isArray() || events.size()>100_000) throw new IllegalArgumentException("Expected membership event array");
        var merged=new HashMap<String,Event>();
        for(var event:snapshot.events) merged.put(event.id,event);
        for(var raw:events) {
            var event=Json.MAPPER.treeToValue(raw,Event.class);
            var previous=merged.putIfAbsent(event.id,event);
            if(previous!=null && !previous.equals(event)) throw new IllegalArgumentException("Conflicting membership event ID");
        }
        if(merged.size()==snapshot.events.size()) return state();
        var next=build(new ArrayList<>(merged.values()));
        if(next.active.isEmpty()) throw new IllegalArgumentException("Cannot remove final cluster member");
        store.putMetadata("membership",Json.bytes(next.events));
        snapshot=next;
        metrics.increment("membership_changes");
        metrics.gauge("cluster_members",next.active.size());
        return state();
    }
    public synchronized Map<String,Object> join(NodeAddress node) throws IOException {
        if(active().stream().anyMatch(n -> n.id().equals(node.id()) && n.url().equals(node.url()))) return state();
        if(active().stream().anyMatch(n -> !n.id().equals(node.id()) && n.url().equals(node.url())))
            throw new IllegalArgumentException("URL already belongs to another physical node");
        return addEvent(node,"JOIN");
    }
    public synchronized Map<String,Object> remove(String nodeId) throws IOException {
        var node=active().stream().filter(n -> n.id().equals(nodeId)).findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Unknown active node"));
        if(active().size()==1) throw new IllegalArgumentException("Cannot remove final cluster member");
        return addEvent(node,"REMOVE");
    }
    private Map<String,Object> addEvent(NodeAddress node,String action) throws IOException {
        long maximum=snapshot.events.stream().mapToLong(Event::timestamp).max().orElse(0);
        if(maximum==Long.MAX_VALUE) throw new IllegalArgumentException("Membership clock exhausted");
        var event=new Event(UUID.randomUUID().toString(),node,action,Math.max(System.currentTimeMillis(),maximum+1),config.id());
        return merge(Json.MAPPER.valueToTree(List.of(event)));
    }

    /** An explicitly removed identity never silently rejoins on process restart. */
    public void bootstrap() throws IOException {
        if(snapshot.events.stream().anyMatch(event -> event.node.id().equals(config.id()))) return;
        var seeds=new ArrayList<>(config.seeds());
        if(seeds.isEmpty()) config.nodes().forEach(node -> seeds.add(node.url()));
        IOException last=null;
        for(int attempt=0;attempt<4;attempt++) for(String url:seeds) {
            if(url.equals(config.url())) continue;
            var seed=new NodeAddress("seed:"+url,url);
            try {
                var state=peers.get(seed,"/admin/cluster").join();
                if(state.path("partitions").asInt(config.partitions())!=config.partitions())
                    throw new IllegalArgumentException("Seed partition count differs");
                merge(state.path("events"));
                // Seed history is authoritative about a deliberately removed identity, even on a fresh disk.
                if(snapshot.events.stream().anyMatch(event -> event.node.id().equals(config.id()))) return;
                var joined=peers.post(seed,"/admin/join",config.self()).join();
                merge(joined.path("events"));
                if(isMember()) return;
            } catch(CompletionException | IOException e) { last=new IOException("Seed bootstrap failed: "+url,e); }
        }
        throw last==null ? new IOException("No reachable seed can admit this node") : last;
    }

    /** Called every second. Histories include tombstones; disconnected members are not removed. */
    public void gossip() {
        if(snapshot.events.stream().noneMatch(event -> event.node.id().equals(config.id()))) {
            try { bootstrap(); }
            catch(IOException e) { metrics.increment("gossip_errors"); return; }
        }
        var candidates=new LinkedHashMap<String,NodeAddress>();
        for(var event:snapshot.events) if(!event.node.id().equals(config.id())) candidates.put(event.node.id(),event.node);
        for(String url:config.seeds()) if(!url.equals(config.url())) candidates.putIfAbsent("seed:"+url,new NodeAddress("seed:"+url,url));
        if(candidates.isEmpty()) return;
        var list=new ArrayList<>(candidates.values());
        var target=list.get(ThreadLocalRandom.current().nextInt(list.size()));
        var body=Map.of("events",snapshot.events);
        try {
            metrics.add("gossip_bytes",Json.bytes(body).length);
            peers.post(target,"/internal/gossip",body).whenComplete((response,error) -> {
                if(error!=null) { metrics.increment("gossip_errors"); return; }
                try { merge(response.path("events")); metrics.increment("gossip_exchanges"); }
                catch(Exception e) { metrics.increment("gossip_errors"); }
            });
        } catch(Exception e) { metrics.increment("gossip_errors"); }
    }

    private Snapshot build(List<Event> events) throws IOException {
        events.sort(EVENT_ORDER);
        var byNode=new TreeMap<String,Event>();
        for(var event:events) byNode.put(event.node.id(),event);
        var active=byNode.values().stream().filter(event -> event.action.equals("JOIN")).map(Event::node).toList();
        if(active.stream().map(NodeAddress::url).distinct().count()!=active.size())
            throw new IllegalArgumentException("Duplicate active peer URLs");
        Ring ring=active.isEmpty() ? null : new Ring(config.partitions(),active);
        try {
            String revision=HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Json.bytes(events)));
            return new Snapshot(List.copyOf(events),List.copyOf(active),ring,revision);
        } catch(NoSuchAlgorithmException e) { throw new IllegalStateException(e); }
    }
}
