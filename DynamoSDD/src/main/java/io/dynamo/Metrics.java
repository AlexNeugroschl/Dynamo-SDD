package io.dynamo;

import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.metrics.DoubleHistogram;
import io.opentelemetry.api.metrics.LongCounter;
import io.opentelemetry.api.metrics.Meter;
import io.opentelemetry.api.metrics.ObservableDoubleGauge;
import io.opentelemetry.exporter.prometheus.PrometheusHttpServer;
import io.opentelemetry.sdk.metrics.Aggregation;
import io.opentelemetry.sdk.metrics.InstrumentSelector;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.metrics.View;
import io.opentelemetry.sdk.metrics.data.MetricData;
import io.opentelemetry.sdk.resources.Resource;
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;

/** Instance-local OpenTelemetry SDK plus a bounded foreground-only admission window. */
public final class Metrics implements AutoCloseable {
    public static final List<Double> LATENCY_BUCKETS = List.of(.0001, .0005, .001,
            .0025, .005, .01, .015, .02, .03, .04, .05, .075, .09, .1, .15, .2, .25, .3, .5, 1., 3.);
    private static final Set<String> STAGES = Set.of("request", "storage", "buffer",
            "routing", "coordination", "quorum", "ring", "reconciliation", "ui", "failure_detection");
    private static final long WINDOW_NANOS = Duration.ofSeconds(60).toNanos();
    // Keeping the most recent observations bounds memory even during extreme request floods.
    private static final int WINDOW_CAPACITY = 65_536;
    private final long[] recordedAt = new long[WINDOW_CAPACITY];
    private final long[] durations = new long[WINDOW_CAPACITY];
    private int head;
    private int size;
    private final LongSupplier nanoClock;
    private final Attributes nodeAttributes;
    private final Meter meter;
    private final SdkMeterProvider provider;
    private final InMemoryMetricReader reader;
    private final Map<String, DoubleHistogram> histograms = new ConcurrentHashMap<>();
    private final Map<String, LongCounter> counters = new ConcurrentHashMap<>();
    private final Map<String, Gauge> gauges = new ConcurrentHashMap<>();

    public Metrics(String nodeId, int prometheusPort) {
        this(nodeId, prometheusPort, System::nanoTime);
    }

    Metrics(String nodeId, int prometheusPort, LongSupplier nanoClock) {
        if (nodeId == null || nodeId.isBlank()) throw new IllegalArgumentException("node ID is required");
        this.nanoClock = nanoClock;
        nodeAttributes = Attributes.of(AttributeKey.stringKey("node"), nodeId);
        reader = InMemoryMetricReader.create();
        var builder = SdkMeterProvider.builder()
                .setResource(Resource.getDefault().merge(Resource.create(Attributes.of(
                        AttributeKey.stringKey("service.name"), "dynamo",
                        AttributeKey.stringKey("service.instance.id"), nodeId))))
                .registerMetricReader(reader);
        for (String stage : STAGES) {
            builder.registerView(InstrumentSelector.builder().setName("dynamo_" + stage + "_duration").build(),
                    View.builder().setAggregation(Aggregation.explicitBucketHistogram(LATENCY_BUCKETS)).build());
        }
        if (prometheusPort >= 0) {
            builder.registerMetricReader(PrometheusHttpServer.builder().setHost("0.0.0.0")
                    .setPort(prometheusPort).build());
        }
        provider = builder.build();
        meter = provider.get("io.dynamo");
        for (String stage : STAGES) {
            histograms.put(stage, meter.histogramBuilder("dynamo_" + stage + "_duration")
                    .setDescription("Elapsed " + stage + " duration")
                    .setUnit("s").build());
        }
        for (String counter : List.of("writes_durable", "writes_buffered", "quorum_timeouts",
                "divergent_versions", "requests", "requests_succeeded", "requests_failed",
                "repair_keys", "background_errors", "background_throttled", "gossip_bytes")) add(counter, 0);
        for (String name : List.of("hints", "buffered", "out_of_sync")) gauge(name, 0);
    }

    /** Records all storage activity; admission samples must be explicitly foregroundStorage(). */
    public void record(String stage, String operation, long nanos) {
        DoubleHistogram histogram = histograms.get(stage);
        if (histogram == null) throw new IllegalArgumentException("Unknown metric stage: " + stage);
        if (nanos < 0) throw new IllegalArgumentException("Duration cannot be negative");
        if (operation == null || operation.isBlank()) throw new IllegalArgumentException("operation is required");
        histogram.record(nanos / 1_000_000_000., nodeAttributes.toBuilder()
                .put("operation", operation).build());
    }

    public void increment(String name) { add(name, 1); }

    public void add(String name, long delta) {
        validateName(name);
        if (delta < 0) throw new IllegalArgumentException("Counter delta cannot be negative");
        counters.computeIfAbsent(name, key -> meter.counterBuilder("dynamo_" + key).build())
                .add(delta, nodeAttributes);
    }

    public void gauge(String name, double value) {
        validateName(name);
        if (!Double.isFinite(value)) throw new IllegalArgumentException("Gauge must be finite");
        gauges.computeIfAbsent(name, key -> {
            var state = new AtomicReference<>(0.);
            ObservableDoubleGauge instrument = meter.gaugeBuilder("dynamo_" + key)
                    .buildWithCallback(measurement -> measurement.record(state.get(), nodeAttributes));
            return new Gauge(state, instrument);
        }).value().set(value);
    }

    /** Call only for user-facing storage work, never flush/repair/handoff/transfer/gossip. */
    public synchronized void foregroundStorage(long nanos) {
        if (nanos < 0) throw new IllegalArgumentException("Duration cannot be negative");
        long now = nanoClock.getAsLong();
        expire(now);
        if (size == WINDOW_CAPACITY) {
            head = (head + 1) % WINDOW_CAPACITY;
            size--;
        }
        int index = (head + size) % WINDOW_CAPACITY;
        recordedAt[index] = now;
        durations[index] = nanos;
        size++;
    }

    /** Exact nearest-rank p99 over the bounded newest samples within the last 60 seconds. */
    public synchronized double foregroundP99Millis() {
        expire(nanoClock.getAsLong());
        if (size == 0) return 0;
        long[] current = new long[size];
        for (int i = 0; i < size; i++) current[i] = durations[(head + i) % WINDOW_CAPACITY];
        Arrays.sort(current);
        return current[(int) Math.ceil(size * .99) - 1] / 1_000_000.;
    }

    private void expire(long now) {
        while (size > 0 && now - recordedAt[head] >= WINDOW_NANOS) {
            head = (head + 1) % WINDOW_CAPACITY;
            size--;
        }
    }

    private static void validateName(String name) {
        if (name == null || !name.matches("[a-z][a-z0-9_]*"))
            throw new IllegalArgumentException("Metric name must be a bounded instrumentation identifier");
    }

    public Collection<MetricData> collect() { return reader.collectAllMetrics(); }

    @Override public void close() { provider.close(); }

    private record Gauge(AtomicReference<Double> value, ObservableDoubleGauge instrument) {}
}
