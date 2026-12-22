package io.dynamo;

import com.fasterxml.jackson.core.type.TypeReference;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

/** A request-local asynchronous fanout state machine; liveness is never membership. */
public final class QuorumCoordinator {
    public record ReadResult(List<VersionedValue> versions, String context, Runnable afterResponse) { }
    public static final class Unavailable extends RuntimeException { public Unavailable(String message) { super(message); } }
    private final NodeConfig config;
    private final Supplier<Ring> ring;
    private final Store store;
    private final PeerClient peers;
    private final Metrics metrics;
    private final Executor storageExecutor;
    private final ScheduledExecutorService scheduler;
    public QuorumCoordinator(NodeConfig config, Supplier<Ring> ring, Store store, PeerClient peers,
            Metrics metrics, Executor storageExecutor, ScheduledExecutorService scheduler) {
        this.config = config; this.ring = ring; this.store = store; this.peers = peers;
        this.metrics = metrics; this.storageExecutor = storageExecutor; this.scheduler = scheduler;
    }
    public ReadResult get(String key, long deadline) throws IOException {
        var state = new State(key, null, false, deadline); state.start();
        long start = System.nanoTime(); waitFor(state, deadline);
        metrics.record("quorum", "get", System.nanoTime() - start);
        List<VersionedValue> leaves = reconcile(state.values());
        if (leaves.size() > 1) metrics.add("divergent_versions", leaves.size() - 1);
        List<VersionedValue> returned = config.conflictMode().equals("LWW") ? Versioning.lww(leaves) : leaves;
        var clock = VectorClock.merge(leaves.stream().map(VersionedValue::clock).toList());
        String context = new CausalContext(clock, state.fastest()).encode();
        return new ReadResult(returned, context, state::afterResponse);
    }
    public String put(String key, byte[] bytes, CausalContext context, long deadline) throws IOException {
        long observed = context.clock().entries().getOrDefault(config.id(), new VectorClock.Entry(1, 0)).counter();
        long timestamp = System.currentTimeMillis();
        for (var entry : context.clock().entries().values()) {
            if (entry.timestamp() == Long.MAX_VALUE) throw new IllegalArgumentException("context timestamp exhausted");
            timestamp = Math.max(timestamp, entry.timestamp() + 1);
        }
        long counter = store.nextCounter(key, observed);
        var clock = context.clock().increment(config.id(), counter, timestamp, 10);
        var version = new VersionedValue(bytes, clock, timestamp, config.id());
        var state = new State(key, List.of(version), true, deadline); state.start();
        long start = System.nanoTime(); waitFor(state, deadline);
        metrics.record("quorum", "put", System.nanoTime() - start);
        return new CausalContext(clock, config.id()).encode();
    }
    private void waitFor(State state, long deadline) {
        try { state.quorum.get(Math.max(1, deadline - System.nanoTime()), TimeUnit.NANOSECONDS); }
        catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new Unavailable("request interrupted"); }
        catch (TimeoutException e) { state.timeout(); throw new Unavailable("quorum not met before deadline"); }
        catch (ExecutionException e) { throw new Unavailable("quorum not met before deadline"); }
    }
    private List<VersionedValue> reconcile(Collection<VersionedValue> versions) {
        long start = System.nanoTime(); var result = Versioning.reconcile(versions);
        metrics.record("reconciliation", "get", System.nanoTime() - start); return result;
    }
    private void repair(State state) {
        try {
            var versions = reconcile(state.values()); if (versions.isEmpty()) return;
            for (Reply reply : state.replies()) {
                // Repair is a version merge, so concurrent arrivals cannot be overwritten.
                if (sameVersions(reply.versions(), versions)) continue;
                replicaWrite(reply.slot(), state.key, versions, false, true, state.partition,
                        System.nanoTime() + Duration.ofMillis(config.requestTimeoutMs()).toNanos())
                        .whenComplete((v, e) -> { if (e == null) metrics.increment("repair_keys"); else metrics.increment("repair_errors"); });
            }
        } catch (RuntimeException e) { metrics.increment("repair_errors"); }
    }
    private static boolean sameVersions(List<VersionedValue> a, List<VersionedValue> b) {
        return new HashSet<>(a).equals(new HashSet<>(b));
    }
    private CompletableFuture<List<VersionedValue>> replicaRead(Slot slot, String key, int partition, long deadline) {
        if (slot.node().id().equals(config.id())) return CompletableFuture.supplyAsync(() -> {
            long start = System.nanoTime();
            try { return store.read(partition, key); } catch (IOException e) { throw new CompletionException(e); }
            finally { metrics.foregroundStorage(System.nanoTime() - start); }
        }, storageExecutor);
        return peers.post(slot.node(), "/internal/read", Map.of("key", key), deadline).thenApply(result ->
                Json.MAPPER.convertValue(result.path("versions"), new TypeReference<List<VersionedValue>>() { }));
    }
    private CompletableFuture<List<VersionedValue>> replicaWrite(Slot slot, String key, List<VersionedValue> versions,
            boolean durable, boolean background, int partition, long deadline) {
        if (slot.node().id().equals(config.id())) return CompletableFuture.supplyAsync(() -> {
            long start = System.nanoTime();
            try {
                if (slot.hintTarget() == null && background) store.writeBackground(partition, key, versions, durable);
                else if (slot.hintTarget() == null) store.write(partition, key, versions, durable);
                else store.writeHint(slot.hintTarget(), partition, key, versions, durable);
                return versions;
            } catch (IOException e) { throw new CompletionException(e); }
            finally { if (!background) metrics.foregroundStorage(System.nanoTime() - start); }
        }, storageExecutor);
        var body = new HashMap<String, Object>(); body.put("key", key); body.put("versions", versions);
        body.put("durable", durable); body.put("background", background);
        if (slot.hintTarget() != null) body.put("hintTarget", slot.hintTarget());
        return peers.post(slot.node(), "/internal/write", body, deadline).thenApply(x -> versions);
    }
    private record Slot(NodeAddress node, String original, String hintTarget, boolean durable) { }
    private record Reply(Slot slot, List<VersionedValue> versions, boolean durable) { }
    private final class State {
        final String key;
        final List<VersionedValue> writing;
        final boolean write;
        final long deadline;
        final int partition;
        final List<NodeAddress> preference;
        final Set<String> attempted = new HashSet<>();
        final Set<String> promoted = new HashSet<>();
        final Map<String, Reply> successful = new java.util.LinkedHashMap<>();
        final CompletableFuture<Void> quorum = new CompletableFuture<>();
        int pending;
        boolean durablePending;
        boolean expired;
        boolean starting = true;
        boolean responseReturned;
        boolean repairScheduled;
        java.util.concurrent.ScheduledFuture<?> deadlineTask;
        State(String key, List<VersionedValue> writing, boolean write, long deadline) {
            this.key = key; this.writing = writing; this.write = write; this.deadline = deadline;
            long start = System.nanoTime(); Ring snapshot = ring.get();
            partition = snapshot.partition(key); preference = snapshot.preferenceList(key);
            metrics.record("ring", write ? "put" : "get", System.nanoTime() - start);
        }
        synchronized void start() {
            int count = Math.min(config.n(), preference.size());
            for (int i = 0; i < count; i++) attempted.add(preference.get(i).id());
            for (int i = 0; i < count; i++) {
                NodeAddress node = preference.get(i); boolean durable = write && i == 0;
                if (node.id().equals(config.id()) || peers.isAvailable(node)) launch(new Slot(node, node.id(), null, durable));
                else replace(node.id(), durable);
            }
            deadlineTask = scheduler.schedule(this::timeout,
                    Math.max(1, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
            starting = false;
            check();
        }
        private synchronized void timeout() {
            if (expired) return;
            expired = true;
            if (!quorum.isDone()) {
                metrics.increment("quorum_timeouts");
                quorum.completeExceptionally(new Unavailable("quorum deadline"));
            }
        }
        synchronized void afterResponse() {
            responseReturned = true;
            scheduleRepair();
        }
        private void scheduleRepair() {
            if (write || repairScheduled) return;
            repairScheduled = true;
            try {
                scheduler.schedule(() -> {
                    synchronized (this) { repairScheduled = false; }
                    repair(this);
                }, 40, TimeUnit.MILLISECONDS);
            } catch (java.util.concurrent.RejectedExecutionException e) {
                repairScheduled = false;
                metrics.increment("repair_errors");
            }
        }
        private void launch(Slot slot) {
            if (expired || System.nanoTime() >= deadline) return;
            pending++; if (slot.durable()) durablePending = true;
            CompletableFuture<List<VersionedValue>> future;
            try { future = write ? replicaWrite(slot, key, writing, slot.durable(), false, partition, deadline)
                    : replicaRead(slot, key, partition, deadline); }
            catch (RuntimeException e) { future = CompletableFuture.failedFuture(e); }
            future.whenComplete((versions, error) -> complete(slot, versions, error));
        }
        private synchronized void complete(Slot slot, List<VersionedValue> versions, Throwable error) {
            pending--; if (slot.durable()) durablePending = false;
            if (error == null) successful.put(slot.node().id(), new Reply(slot, versions, slot.durable()));
            else if (!expired) replace(slot.original(), slot.durable());
            check();
            // A stale reply may arrive after the first repair pass; schedule another
            // bounded pass once that response has actually been observed.
            if (!write && responseReturned && error == null) scheduleRepair();
        }
        private void replace(String intended, boolean durable) {
            for (NodeAddress candidate : preference) {
                if (!attempted.add(candidate.id())) continue;
                if (!candidate.id().equals(config.id()) && !peers.isAvailable(candidate)) continue;
                launch(new Slot(candidate, intended, intended, durable)); return;
            }
        }
        private void check() {
            // Completed/failed futures can call complete() inline during startup.
            // All original replica slots must launch before deciding none remain.
            if (starting) return;
            boolean durable = successful.values().stream().anyMatch(Reply::durable);
            int required = write ? config.w() : config.r();
            if (successful.size() >= required && (!write || !config.strictDurability() || durable)) quorum.complete(null);
            if (write && config.strictDurability() && !durable && !durablePending && !expired) {
                for (Reply reply : List.copyOf(successful.values())) {
                    if (promoted.add(reply.slot().node().id())) {
                        Slot old = reply.slot(); launch(new Slot(old.node(), old.original(), old.hintTarget(), true)); return;
                    }
                }
            }
            if (pending == 0 && !quorum.isDone()) quorum.completeExceptionally(new Unavailable("insufficient healthy distinct replicas"));
            if (pending == 0 && quorum.isDone() && deadlineTask != null) deadlineTask.cancel(false);
        }
        synchronized List<VersionedValue> values() { return successful.values().stream().flatMap(x -> x.versions().stream()).toList(); }
        synchronized List<Reply> replies() { return List.copyOf(successful.values()); }
        synchronized String fastest() { return successful.isEmpty() ? config.id() : successful.keySet().iterator().next(); }
    }
}
