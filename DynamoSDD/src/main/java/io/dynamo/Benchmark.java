package io.dynamo;

import io.opentelemetry.api.common.AttributeKey;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

/** Development benchmark: real loopback HTTP, isolated RocksDB nodes, measured failures included. */
public final class Benchmark {
    private Benchmark() {}
    public record Check(String status, Double measured, double limit, String evidence) {}
    private record Sample(String operation, String key, long nanos, boolean success, int status, String node, String error) {}
    private record Histogram(String name, String operation, List<Double> bounds, List<Long> counts) {}

    public static long percentile(long[] samples, double quantile) {
        if (samples.length == 0 || !Double.isFinite(quantile) || quantile <= 0 || quantile > 1)
            throw new IllegalArgumentException("nonempty samples and quantile in (0,1] required");
        long[] sorted = samples.clone(); Arrays.sort(sorted);
        return sorted[(int) Math.ceil(sorted.length * quantile) - 1];
    }

    public static Check upperLimit(Double measured, double limit, String evidence) {
        if (measured == null || !Double.isFinite(measured)) return new Check("UNVERIFIED", null, limit, evidence);
        return new Check(measured < limit ? "PASS" : "FAIL", measured, limit, evidence);
    }

    public static Check bucketLimit(double lower, double upper, double limit) {
        String status = upper < limit ? "PASS" : lower >= limit ? "FAIL" : "UNVERIFIED";
        return new Check(status, Double.isFinite(upper) ? upper : null, limit,
                "Histogram p99.9 is in [" + lower + ", " + upper + "] seconds; upper bound is conservative, not an exact percentile.");
    }

    public static void main(String[] args) throws Exception {
        var options = options(args);
        int samples = Integer.parseInt(options.getOrDefault("samples", "2000"));
        int warmup = Integer.parseInt(options.getOrDefault("warmup", "200"));
        int concurrency = Integer.parseInt(options.getOrDefault("concurrency", "4"));
        if (samples < 2 || warmup < 0 || concurrency < 1 || concurrency > 128 || samples > 1_000_000)
            throw new IllegalArgumentException("samples 2..1000000, warmup >=0, concurrency 1..128 required");
        Path output = Path.of(options.getOrDefault("output", "target/benchmark.json")).toAbsolutePath().normalize();
        Path target = Path.of("target").toAbsolutePath().normalize(); Files.createDirectories(target);
        Path data = Files.createTempDirectory(target, "benchmark-");
        var addresses = new ArrayList<NodeAddress>();
        var reservations = new ArrayList<ServerSocket>();
        for (int i=1; i<=4; i++) {
            var socket = new ServerSocket(0); reservations.add(socket);
            addresses.add(new NodeAddress("b" + i, "http://127.0.0.1:" + socket.getLocalPort()));
        }
        for (var socket : reservations) socket.close();
        var nodes = new ArrayList<DynamoNode>();
        var crashNodes = new ArrayList<DynamoNode>();
        var phases = new LinkedHashMap<String,Object>();
        var checks = new LinkedHashMap<String,Check>();
        String started = Instant.now().toString();
        int exit = 1;
        try (var http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(2)).build()) {
            var configs = clusterConfigs(addresses, data, "ANY_W");
            for (var config : configs) { var node = new DynamoNode(config); nodes.add(node); node.start(); }
            Ring ring = nodes.getFirst().cluster().ring();
            System.err.println("Warming up " + warmup + " operations on four real HTTP/RocksDB nodes…");
            workload(http, ring, warmup, concurrency, "warmup", null);
            var before = snapshot(nodes);
            System.err.println("Measuring normal phase (" + samples + " HTTP operations)…");
            var normal = workload(http, ring, samples, concurrency, "normal", null);
            // Request metrics are recorded after response-body completion; let late callbacks settle.
            Thread.sleep(100);
            var normalEnd = snapshot(nodes);
            phases.put("normal", summarize(normal));
            evaluatePhase("normal", normal, checks);
            componentChecks("normal", before, normalEnd, checks);
            phases.put("normalComponentBreakdown", breakdown(before, normalEnd));
            var normalLoad = respondingNodes(normal, addresses);
            phases.put("normalCoordinators", normalLoad);
            checks.put("normal_request_load_max_relative_deviation", upperLimit(deviation(normalLoad.values()), .15,
                    "Actual X-Dynamo-Node response headers; normal-phase uniform hashed keys, four physical nodes."));
            Map<String,Long> keyDistribution = new LinkedHashMap<>(); addresses.forEach(n -> keyDistribution.put(n.id(),0L));
            for (int i=0;i<(samples+1)/2;i++) keyDistribution.merge(ring.preferenceList("benchmark-normal-"+i).getFirst().id(),1L,Long::sum);
            phases.put("normalKeyDistribution", keyDistribution);
            checks.put("normal_key_distribution_max_relative_deviation", upperLimit(deviation(keyDistribution.values()), .15,
                    "Measured normal-phase key primary ownership; finite sample variation is retained."));

            String failedNode = addresses.getLast().id();
            nodes.getLast().close();
            var survivors = nodes.subList(0, nodes.size()-1);
            System.err.println("Measuring one-primary-down phase (" + failedNode + ", " + samples + " operations)…");
            // Exclude shutdown and warmup from the second set of component histogram deltas.
            var faultStart = snapshot(survivors);
            var fault = workload(http, ring, samples, concurrency, "fault", failedNode);
            Thread.sleep(100);
            phases.put("onePrimaryDown", summarize(fault));
            phases.put("failedNode", failedNode);
            evaluatePhase("fault", fault, checks);
            var faultEnd = snapshot(survivors);
            componentChecks("fault", faultStart, faultEnd, checks);
            phases.put("onePrimaryDownComponentBreakdown", breakdown(faultStart, faultEnd));
            var detection = histogramP999(faultStart, faultEnd, "dynamo_failure_detection_duration");
            phases.put("onePrimaryDownFailureDetection", detection);
            checks.put("failure_detection_rpc_p999_ms", detection == null
                    ? new Check("UNVERIFIED", null, 100, "No failed RPC attempts were observed in the one-primary-down phase.")
                    : bucketCheck(detection, .1, 1000, "Histogram p99.9 of every failed internal RPC attempt (issue -> failure known, so the coordinator can substitute) on the survivors while "
                        + failedNode + " was down; n=" + detection.get("count") + "; bounds in ms, upper bound is conservative."));

            System.err.println("Measuring recovery: restarting " + failedNode + " under foreground load…");
            recovery(http, ring, nodes, configs, fault, concurrency, phases, checks);
            System.err.println("Measuring control-console API actions…");
            controlUi(http, addresses, Math.max(200, samples / 2), phases, checks);
            System.err.println("Measuring abrupt all-node crash durability (REQUIRE_DURABLE_IN_W)…");
            crashDurability(http, data, Math.max(100, samples / 4), concurrency, crashNodes, phases, checks);
            checks.put("monitoring_visibility_seconds", new Check("UNVERIFIED", null, 3,
                    "Not measurable in this Docker-free native run; measured against live Prometheus/Grafana by scripts/visibility.ps1 (see specs/validation.md)."));
            exit = checks.values().stream().anyMatch(c -> c.status().equals("FAIL")) ? 1 : 0;
        } catch (Exception | LinkageError error) {
            phases.put("executionError", error.getClass().getSimpleName() + ": " + error.getMessage());
            throw error;
        } finally {
            for (int i=nodes.size()-1;i>=0;i--) nodes.get(i).close();
            for (var node : crashNodes) node.close();
            var report = new LinkedHashMap<String,Object>();
            report.put("startedAt", started); report.put("finishedAt", Instant.now().toString());
            report.put("environment", Map.of("java", System.getProperty("java.version"), "vm", System.getProperty("java.vm.name"),
                    "os", System.getProperty("os.name") + " " + System.getProperty("os.version"), "arch", System.getProperty("os.arch"),
                    "processors", Runtime.getRuntime().availableProcessors(), "dataDirectory", data.toString(), "nodes", addresses));
            report.put("workload", Map.of("samplesPerPhase", samples, "warmupOperations", warmup, "concurrency", concurrency,
                    "payloadBytes", 128, "replicas", 3, "readQuorum", 2, "writeQuorum", 2,
                    "durabilityMode", "ANY_W (crash phase: REQUIRE_DURABLE_IN_W)", "requestTimeoutMs", 180, "rpcTimeoutMs", 80));
            report.put("phases", phases); report.put("checks", checks);
            report.put("measuredThresholdFailure", exit != 0);
            report.put("unverifiedChecks", checks.entrySet().stream().filter(e -> e.getValue().status().equals("UNVERIFIED")).map(Map.Entry::getKey).toList());
            report.put("scope", "Development loopback evidence with 128-byte objects, all nodes in one JVM on one machine; not production SLO certification. Warmup excluded. Data retained for inspection. No Docker required.");
            report.put("componentScope", "SDK histogram deltas across active nodes; background operations (flush, hint delivery, anti-entropy repair, transfer import, read repair writes) carry background_* labels and are excluded. Storage reads still include maintenance reads, so storage read figures are conservative. Quantiles are interval bounds, not exact samples.");
            if (output.getParent()!=null) Files.createDirectories(output.getParent());
            Files.write(output, Json.MAPPER.writerWithDefaultPrettyPrinter().writeValueAsBytes(report));
            System.out.println("Benchmark report: " + output);
            System.out.println("Measured checks: " + checks.values().stream().filter(c -> c.status().equals("PASS")).count() + " pass, "
                    + checks.values().stream().filter(c -> c.status().equals("FAIL")).count() + " fail, "
                    + checks.values().stream().filter(c -> c.status().equals("UNVERIFIED")).count() + " unverified");
        }
        if (exit != 0) System.exit(exit);
    }

    private static Map<String,String> options(String[] args) {
        var result = new LinkedHashMap<String,String>();
        for (int i=0;i<args.length;i+=2) {
            if (i+1>=args.length || !List.of("--samples","--warmup","--concurrency","--output").contains(args[i]))
                throw new IllegalArgumentException("Options: --samples N --warmup N --concurrency N --output path");
            result.put(args[i].substring(2),args[i+1]);
        }
        return result;
    }

    private static List<Sample> workload(HttpClient http, Ring ring, int attempts, int concurrency, String phase, String failed) throws Exception {
        return workload(http, ring, attempts, concurrency, phase, failed, () -> false);
    }

    private static List<Sample> workload(HttpClient http, Ring ring, int attempts, int concurrency, String phase, String failed,
            java.util.function.BooleanSupplier stop) throws Exception {
        var results = new ConcurrentLinkedQueue<Sample>();
        var sequence = new AtomicInteger();
        byte[] payload = new byte[128]; Arrays.fill(payload,(byte)'d');
        String base64 = Base64.getEncoder().encodeToString(payload);
        try (var workers = Executors.newFixedThreadPool(concurrency)) {
            var futures = new ArrayList<java.util.concurrent.Future<?>>();
            for (int worker=0;worker<concurrency;worker++) futures.add(workers.submit(() -> {
                for (;;) {
                    int pair = sequence.getAndIncrement(); if (pair*2>=attempts || stop.getAsBoolean()) return;
                    String key = "benchmark-" + phase + "-" + pair;
                    if (failed!=null) {
                        int suffix=0;
                        while (ring.preferenceList(key).subList(0,3).stream().noneMatch(n -> n.id().equals(failed))) key="benchmark-"+phase+"-"+pair+"-"+(suffix++);
                    }
                    var target = ring.preferenceList(key).stream().filter(n -> !n.id().equals(failed)).findFirst().orElseThrow();
                    try {
                        results.add(perform(http,target,"put",key,base64));
                        if (pair*2+1<attempts) results.add(perform(http,target,"get",key,base64));
                    } catch (Exception e) { throw new RuntimeException(e); }
                }
            }));
            for (var future:futures) future.get();
        }
        return List.copyOf(results);
    }

    private static Sample perform(HttpClient http, NodeAddress node, String operation, String key, String base64) {
        long start=System.nanoTime();
        try {
            HttpRequest request;
            if (operation.equals("put")) request=HttpRequest.newBuilder(URI.create(node.url()+"/v1/kv"))
                    .timeout(Duration.ofSeconds(2)).header("Content-Type","application/json")
                    .PUT(HttpRequest.BodyPublishers.ofByteArray(Json.bytes(Map.of("key",key,"value",base64)))).build();
            else request=HttpRequest.newBuilder(URI.create(node.url()+"/v1/kv?key="+key)).timeout(Duration.ofSeconds(2)).GET().build();
            var response=http.send(request,HttpResponse.BodyHandlers.ofByteArray());
            boolean success=response.statusCode()==200;
            String error=success ? "" : new String(response.body(),StandardCharsets.UTF_8);
            if (success && operation.equals("get")) {
                success=false;
                for (var version:Json.tree(response.body()).path("versions")) if (base64.equals(version.path("value").asText())) success=true;
                if(!success) error="Expected written payload absent from quorum read";
            }
            return new Sample(operation,key,System.nanoTime()-start,success,response.statusCode(),response.headers().firstValue("X-Dynamo-Node").orElse("unknown"),error);
        } catch (Exception e) { return new Sample(operation,key,System.nanoTime()-start,false,0,"unknown",e.getClass().getSimpleName()+": "+e.getMessage()); }
    }

    private static Map<String,Object> summarize(List<Sample> samples) {
        var result=new LinkedHashMap<String,Object>();
        result.put("attempts",samples.size()); result.put("successes",samples.stream().filter(Sample::success).count());
        result.put("errors",samples.stream().filter(s -> !s.success()).limit(20).toList());
        result.put("errorCount",samples.stream().filter(s -> !s.success()).count());
        result.put("completionRatio",samples.isEmpty()?null:samples.stream().filter(Sample::success).count()/(double)samples.size());
        for(String operation:List.of("get","put")) {
            long[] all=samples.stream().filter(s -> s.operation().equals(operation)).mapToLong(Sample::nanos).toArray();
            long[] success=samples.stream().filter(s -> s.operation().equals(operation)&&s.success()).mapToLong(Sample::nanos).toArray();
            result.put(operation,Map.of("allAttempts",statistics(all),"successful",statistics(success)));
        }
        return result;
    }

    private static Map<String,Object> statistics(long[] samples) {
        var stats=new LinkedHashMap<String,Object>(); stats.put("count",samples.length);
        if(samples.length>0) {
            stats.put("meanMs",Arrays.stream(samples).average().orElseThrow()/1_000_000.);
            stats.put("p99Ms",percentile(samples,.99)/1_000_000.);
            stats.put("p999Ms",percentile(samples,.999)/1_000_000.);
            stats.put("maxMs",Arrays.stream(samples).max().orElseThrow()/1_000_000.);
        }
        return stats;
    }

    private static void evaluatePhase(String phase,List<Sample> samples,Map<String,Check> checks) {
        for(String operation:List.of("get","put")) {
            long[] times=samples.stream().filter(s -> s.operation().equals(operation)&&s.success()).mapToLong(Sample::nanos).toArray();
            checks.put(phase+"_"+operation+"_end_to_end_p999_ms",upperLimit(times.length==0?null:percentile(times,.999)/1_000_000.,300,
                    "Exact nearest-rank p99.9 of "+times.length+" successful HTTP operations; failed attempts reported separately."));
        }
        double completion=samples.isEmpty()?Double.NaN:samples.stream().filter(Sample::success).count()/(double)samples.size();
        checks.put(phase+"_completion_ratio",new Check(Double.isNaN(completion)?"UNVERIFIED":completion>=.999?"PASS":"FAIL",
                Double.isNaN(completion)?null:completion,.999,"Measured successful paired PUT/GET payload checks / all HTTP attempts; target >=99.9%."));
    }

    private static Map<String,Long> respondingNodes(List<Sample> samples,List<NodeAddress> nodes) {
        var result=new LinkedHashMap<String,Long>(); nodes.forEach(n -> result.put(n.id(),0L));
        samples.stream().filter(Sample::success).forEach(s -> result.merge(s.node(),1L,Long::sum)); return result;
    }
    private static Double deviation(Collection<Long> counts) {
        double mean=counts.stream().mapToLong(Long::longValue).average().orElse(0);
        return mean==0?null:counts.stream().mapToDouble(n -> Math.abs(n-mean)/mean).max().orElseThrow();
    }

    private static Map<String,Histogram> snapshot(List<DynamoNode> nodes) {
        var result=new LinkedHashMap<String,Histogram>();
        for(var node:nodes) for(var metric:node.metrics().collect()) {
            if(metric.getHistogramData().getPoints().isEmpty()) continue;
            for(var point:metric.getHistogramData().getPoints()) {
                String operation=point.getAttributes().get(AttributeKey.stringKey("operation"));
                String key=node.config().id()+"|"+metric.getName()+"|"+operation;
                result.put(key,new Histogram(metric.getName(),operation,point.getBoundaries(),point.getCounts()));
            }
        }
        return result;
    }

    private static List<NodeConfig> clusterConfigs(List<NodeAddress> addresses, Path data, String durableMode) {
        var configs = new ArrayList<NodeConfig>();
        for (var address : addresses) configs.add(new NodeConfig(address.id(), address.url(), data.resolve(address.id()), addresses,
                addresses.stream().map(NodeAddress::url).toList(), 256, 3, 2, 2, -1, 180, 80,
                100, true, durableMode, "SEMANTIC", "http://localhost:3000"));
        return configs;
    }

    private static List<NodeAddress> reserveAddresses(String prefix) throws java.io.IOException {
        var addresses = new ArrayList<NodeAddress>(); var reservations = new ArrayList<ServerSocket>();
        try {
            for (int i=1;i<=4;i++) { var socket = new ServerSocket(0); reservations.add(socket);
                addresses.add(new NodeAddress(prefix + i, "http://127.0.0.1:" + socket.getLocalPort())); }
        } finally { for (var socket : reservations) socket.close(); }
        return addresses;
    }

    /** Restart the failed node under live load; time hint drain + replica catch-up without client repair. */
    private static void recovery(HttpClient http, Ring ring, List<DynamoNode> nodes, List<NodeConfig> configs, List<Sample> fault,
            int concurrency, Map<String,Object> phases, Map<String,Check> checks) throws Exception {
        var survivors = List.copyOf(nodes.subList(0, nodes.size()-1));
        var faultKeys = fault.stream().filter(s -> s.success() && s.operation().equals("put")).map(Sample::key).distinct().toList();
        int hintsBefore = 0; for (var node : survivors) hintsBefore += node.store().hints().size();
        var restarted = new DynamoNode(configs.getLast()); nodes.set(nodes.size()-1, restarted); restarted.start();
        long started = System.nanoTime(), timeout = Duration.ofSeconds(60).toNanos();
        var converged = new java.util.concurrent.atomic.AtomicLong(-1);
        var issued = new AtomicInteger();
        Thread monitor = Thread.ofPlatform().daemon().name("benchmark-convergence").start(() -> {
            while (System.nanoTime() - started < timeout) {
                try {
                    int hints = 0; for (var node : survivors) hints += node.store().hints().size();
                    boolean caughtUp = hints == 0;
                    for (int i=0; caughtUp && i<faultKeys.size(); i++) {
                        String key = faultKeys.get(i);
                        caughtUp = !restarted.store().read(ring.partition(key), key).isEmpty();
                    }
                    if (caughtUp) { converged.set(System.nanoTime() - started); return; }
                    Thread.sleep(25);
                } catch (InterruptedException e) { return; } catch (Exception ignored) { }
            }
        });
        // Foreground load runs for the whole convergence window (at least 200 operations).
        var load = workload(http, ring, Integer.MAX_VALUE, concurrency, "recovery", null,
                () -> { int n = issued.incrementAndGet(); return n > 200 && (converged.get() >= 0 || System.nanoTime() - started >= timeout); });
        monitor.join();
        Thread.sleep(100);
        var summary = summarize(load);
        var result = new LinkedHashMap<String,Object>();
        result.put("restartedNode", configs.getLast().id()); result.put("hintsQueuedOnSurvivorsAtRestart", hintsBefore);
        result.put("faultPhaseKeysChecked", faultKeys.size());
        result.put("convergenceSeconds", converged.get() < 0 ? null : converged.get() / 1e9);
        result.put("foreground", summary);
        phases.put("recovery", result);
        long[] times = load.stream().filter(Sample::success).mapToLong(Sample::nanos).toArray();
        double completion = load.isEmpty() ? 0 : load.stream().filter(Sample::success).count() / (double) load.size();
        Double p999 = times.length == 0 ? null : percentile(times, .999) / 1e9;
        String evidence = "Exact p99.9 of " + times.length + " successful foreground HTTP ops issued while " + hintsBefore
                + " queued hints drained and the restarted replica caught up; completion " + completion + "; convergence "
                + (converged.get() < 0 ? "NOT reached within 60s" : converged.get() / 1e9 + "s") + ".";
        Check check = upperLimit(p999, .3, evidence);
        if (converged.get() < 0 || completion < .999) check = new Check("FAIL", p999, .3, evidence);
        checks.put("background_convergence_foreground_slo", check);
        checks.put("recovery_converged_without_client_repair", new Check(converged.get() >= 0 ? "PASS" : "FAIL",
                converged.get() < 0 ? null : converged.get() / 1e9, 60,
                "Seconds until survivors held no hints and the restarted node stored every one of " + faultKeys.size()
                        + " fault-phase keys, with no client reads of those keys (functional SC-001; 60s is the benchmark timeout, not a spec SLO)."));
    }

    /** The console is a same-origin page; each action is one of these API calls. */
    private static void controlUi(HttpClient http, List<NodeAddress> addresses, int actions, Map<String,Object> phases, Map<String,Check> checks) {
        byte[] payload = "console".getBytes(StandardCharsets.UTF_8);
        String base64 = Base64.getEncoder().encodeToString(payload);
        var samples = new ArrayList<Sample>();
        String[] kinds = {"page", "cluster", "settings", "put", "get"};
        for (int i=0;i<actions;i++) {
            var node = addresses.get(i % addresses.size()); String kind = kinds[i % kinds.length]; String key = "console-" + (i / kinds.length);
            if (kind.equals("put") || kind.equals("get")) { samples.add(perform(http, node, kind, key, base64)); continue; }
            String path = kind.equals("page") ? "/" : kind.equals("cluster") ? "/admin/cluster" : "/admin/settings";
            long start = System.nanoTime();
            try {
                var response = http.send(HttpRequest.newBuilder(URI.create(node.url() + path)).timeout(Duration.ofSeconds(5)).GET().build(),
                        HttpResponse.BodyHandlers.ofByteArray());
                samples.add(new Sample(kind, path, System.nanoTime()-start, response.statusCode()==200, response.statusCode(), node.id(), ""));
            } catch (Exception e) { samples.add(new Sample(kind, path, System.nanoTime()-start, false, 0, node.id(), e.toString())); }
        }
        long[] all = samples.stream().mapToLong(Sample::nanos).toArray();
        long failures = samples.stream().filter(s -> !s.success()).count();
        var result = new LinkedHashMap<String,Object>(); result.put("actions", samples.size()); result.put("failures", failures);
        result.put("allActions", statistics(all));
        for (String kind : kinds) result.put(kind, statistics(samples.stream().filter(s -> s.operation().equals(kind)).mapToLong(Sample::nanos).toArray()));
        phases.put("controlConsole", result);
        double p999 = percentile(all, .999) / 1e9;
        String evidence = "Exact p99.9 over all " + all.length + " attempts (failures included: " + failures + ") of the console's same-origin calls"
                + " (page load, cluster view, settings, put, get) against all four nodes; browser rendering/JavaScript time excluded.";
        checks.put("control_ui_p999_seconds", failures > 0 ? new Check("FAIL", p999, 3, evidence) : upperLimit(p999, 3, evidence));
    }

    /** Fresh strict-durability cluster: acknowledge writes, crash every node abruptly, count acknowledged values missing. */
    private static void crashDurability(HttpClient http, Path data, int writes, int concurrency, List<DynamoNode> crashNodes,
            Map<String,Object> phases, Map<String,Check> checks) throws Exception {
        var addresses = reserveAddresses("c");
        var configs = clusterConfigs(addresses, data.resolve("crash"), "REQUIRE_DURABLE_IN_W");
        for (var config : configs) { var node = new DynamoNode(config); crashNodes.add(node); node.start(); }
        Ring ring = crashNodes.getFirst().cluster().ring();
        var acked = new ConcurrentLinkedQueue<String>(); var sequence = new AtomicInteger();
        byte[] payload = new byte[128]; Arrays.fill(payload, (byte) 'x'); String base64 = Base64.getEncoder().encodeToString(payload);
        try (var workers = Executors.newFixedThreadPool(concurrency)) {
            var futures = new ArrayList<java.util.concurrent.Future<?>>();
            for (int w=0;w<concurrency;w++) futures.add(workers.submit(() -> {
                for (int i; (i = sequence.getAndIncrement()) < writes;) {
                    String key = "crash-" + i;
                    var sample = perform(http, ring.preferenceList(key).getFirst(), "put", key, base64);
                    if (sample.success()) acked.add(key);
                }
            }));
            for (var future : futures) future.get();
        }
        // Crash immediately after the last acknowledgement: unflushed RAM buffers are lost.
        int bufferedAtCrash = 0; for (var node : crashNodes) bufferedAtCrash += node.store().bufferedCount();
        for (var node : crashNodes) node.crash();
        int missing = 0;
        var stores = new ArrayList<RocksStore>(); var metrics = new Metrics("crash-check", -1);
        try {
            for (var config : configs) stores.add(new RocksStore(config.dataDir(), config.partitions(), metrics));
            for (String key : acked) {
                boolean found = false;
                for (var store : stores) {
                    for (var version : store.read(ring.partition(key), key)) if (Arrays.equals(version.value(), payload)) found = true;
                    if (found) break;
                }
                if (!found) missing++;
            }
        } finally { for (var store : stores) store.close(); metrics.close(); }
        var result = new LinkedHashMap<String,Object>();
        result.put("attempted", writes); result.put("acknowledged", acked.size());
        result.put("bufferedEntriesDiscardedAtCrash", bufferedAtCrash); result.put("acknowledgedMissingAfterRestart", missing);
        phases.put("crashDurability", result);
        String evidence = acked.size() + "/" + writes + " PUTs acknowledged under REQUIRE_DURABLE_IN_W, then all four nodes crashed with "
                + bufferedAtCrash + " buffered entries discarded; acknowledged values missing from every reopened replica: " + missing + ".";
        checks.put("durable_silent_data_drops", new Check(acked.isEmpty() ? "UNVERIFIED" : missing == 0 ? "PASS" : "FAIL",
                (double) missing, 0, evidence));
    }

    private static Map<String,Object> histogramP999(Map<String,Histogram> start, Map<String,Histogram> end, String name) {
        long[] counts = null; List<Double> bounds = null;
        for (var entry : end.entrySet()) {
            var h = entry.getValue(); if (!h.name().equals(name)) continue;
            if (counts == null) { counts = new long[h.counts().size()]; bounds = h.bounds(); }
            var previous = start.get(entry.getKey());
            for (int i=0;i<counts.length;i++) counts[i] += Math.max(0, h.counts().get(i) - (previous==null?0:previous.counts().get(i)));
        }
        if (counts == null) return null;
        long total = Arrays.stream(counts).sum(); if (total == 0) return null;
        long rank = (long) Math.ceil(total * .999), cumulative = 0; int index = 0;
        for (; index < counts.length; index++) { cumulative += counts[index]; if (cumulative >= rank) break; }
        var result = new LinkedHashMap<String,Object>(); result.put("count", total);
        result.put("p999LowerSeconds", index == 0 ? 0. : bounds.get(index-1));
        result.put("p999UpperSeconds", index >= bounds.size() ? Double.POSITIVE_INFINITY : bounds.get(index));
        result.put("maxBucketUpperSeconds", lastNonEmpty(counts, bounds));
        return result;
    }

    private static Check bucketCheck(Map<String,Object> p999, double limitSeconds, double scale, String evidence) {
        double lower = (Double) p999.get("p999LowerSeconds"), upper = (Double) p999.get("p999UpperSeconds");
        String status = upper < limitSeconds ? "PASS" : lower >= limitSeconds ? "FAIL" : "UNVERIFIED";
        return new Check(status, Double.isFinite(upper) ? upper * scale : null, limitSeconds * scale, evidence);
    }

    /** Per stage/operation observation count and p99.9 bucket bounds, all nodes combined. */
    private static Map<String,Object> breakdown(Map<String,Histogram> start, Map<String,Histogram> end) {
        var merged=new java.util.TreeMap<String,long[]>(); var boundsByKey=new LinkedHashMap<String,List<Double>>();
        for(var entry:end.entrySet()) {
            var h=entry.getValue(); String key=h.name().replace("dynamo_","").replace("_duration","")+"/"+h.operation();
            var previous=start.get(entry.getKey());
            long[] counts=merged.computeIfAbsent(key,k -> new long[h.counts().size()]); boundsByKey.putIfAbsent(key,h.bounds());
            for(int i=0;i<counts.length;i++) counts[i]+=Math.max(0,h.counts().get(i)-(previous==null?0:previous.counts().get(i)));
        }
        var result=new LinkedHashMap<String,Object>();
        merged.forEach((key,counts) -> {
            long total=Arrays.stream(counts).sum(); if(total==0) return;
            var bounds=boundsByKey.get(key); long rank=(long)Math.ceil(total*.999),cumulative=0; int index=0;
            for(;index<counts.length;index++) { cumulative+=counts[index]; if(cumulative>=rank) break; }
            var row=new LinkedHashMap<String,Object>(); row.put("count",total);
            row.put("p999LowerSeconds",index==0?0.:bounds.get(index-1));
            row.put("p999UpperSeconds",index>=bounds.size()?null:bounds.get(index));
            row.put("maxBucketUpperSeconds",lastNonEmpty(counts,bounds));
            result.put(key,row);
        });
        return result;
    }

    private static Double lastNonEmpty(long[] counts, List<Double> bounds) {
        for(int i=counts.length-1;i>=0;i--) if(counts[i]>0) return i>=bounds.size()?null:bounds.get(i);
        return null;
    }

    private static void componentChecks(String phase,Map<String,Histogram> start,Map<String,Histogram> end,Map<String,Check> checks) {
        Map<String,Double> limits=Map.of("request",.2,"routing",.05,"coordination",.2,"quorum",.1,"storage",.05,"buffer",.015,"ring",.005,"reconciliation",.03);
        for(var limit:limits.entrySet()) {
            List<Long> counts=null; List<Double> bounds=null;
            for(var entry:end.entrySet()) {
                var histogram=entry.getValue();
                if(!histogram.name().equals("dynamo_"+limit.getKey()+"_duration") || (histogram.operation()!=null && histogram.operation().contains("background"))) continue;
                if(counts==null) { counts=new ArrayList<>(); for(int i=0;i<histogram.counts().size();i++) counts.add(0L); bounds=histogram.bounds(); }
                var previous=start.get(entry.getKey());
                for(int i=0;i<counts.size();i++) counts.set(i,counts.get(i)+Math.max(0,histogram.counts().get(i)-(previous==null?0:previous.counts().get(i))));
            }
            long total=counts==null?0:counts.stream().mapToLong(Long::longValue).sum();
            Check check;
            if(total==0) check=new Check("UNVERIFIED",null,limit.getValue(),"No measured post-warmup histogram observations.");
            else {
                long rank=(long)Math.ceil(total*.999),cumulative=0; int index=0;
                for(;index<counts.size();index++) { cumulative+=counts.get(index); if(cumulative>=rank) break; }
                double lower=index==0?0:bounds.get(index-1);
                double upper=index>=bounds.size()?Double.POSITIVE_INFINITY:bounds.get(index);
                check=bucketLimit(lower,upper,limit.getValue());
            }
            checks.put(phase+"_"+limit.getKey()+"_component_p999_seconds",check);
        }
    }
}
