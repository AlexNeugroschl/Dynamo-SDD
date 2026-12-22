package io.dynamo;

import static org.junit.jupiter.api.Assertions.*;

import io.opentelemetry.sdk.metrics.data.MetricData;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class MetricsTest {
    @Test void recordsRealSdkHistogramsCountersAndCurrentGauges() throws Exception {
        try (var metrics = new Metrics("test-node", -1)) {
            metrics.record("request", "put", 20_000_000);
            metrics.increment("requests");
            metrics.add("writes_durable", 2);
            metrics.gauge("hints", 3);
            metrics.gauge("hints", 1);
            var samples = metrics.collect();
            MetricData duration = samples.stream().filter(m -> m.getName().equals("dynamo_request_duration")).findFirst().orElseThrow();
            var point = duration.getHistogramData().getPoints().iterator().next();
            assertEquals(1, point.getCount());
            assertEquals(.02, point.getSum(), .000001);
            assertTrue(point.getBoundaries().contains(.3));
            assertTrue(point.getAttributes().asMap().values().contains("test-node"));
            assertTrue(point.getAttributes().asMap().values().contains("put"));
            var hints = samples.stream().filter(m -> m.getName().equals("dynamo_hints")).findFirst().orElseThrow();
            assertEquals(1, hints.getDoubleGaugeData().getPoints().iterator().next().getValue());
            var durable = samples.stream().filter(m -> m.getName().equals("dynamo_writes_durable")).findFirst().orElseThrow();
            assertEquals(2, durable.getLongSumData().getPoints().iterator().next().getValue());
            assertThrows(IllegalArgumentException.class, () -> metrics.add("requests", -1));
        }
    }

    @Test void trailingWindowExcludesBackgroundAndExpiresWithoutWallClockSleep() throws Exception {
        var clock = new AtomicLong(1_000_000_000L);
        try (var metrics = new Metrics("window", -1, clock::get)) {
            assertEquals(0, metrics.foregroundP99Millis());
            metrics.record("storage", "background", 900_000_000);
            assertEquals(0, metrics.foregroundP99Millis());
            metrics.foregroundStorage(10_000_000);
            metrics.foregroundStorage(60_000_000);
            assertEquals(60, metrics.foregroundP99Millis());
            clock.addAndGet(Duration.ofSeconds(61).toNanos());
            assertEquals(0, metrics.foregroundP99Millis());
            metrics.foregroundStorage(5_000_000);
            assertEquals(5, metrics.foregroundP99Millis());
        }
    }

    @Test void prometheusExposesActualNamesBucketsAndIndependentNodeResources() throws Exception {
        int port;
        try (var socket = new ServerSocket(0)) { port = socket.getLocalPort(); }
        try (var metrics = new Metrics("export-node", port);
             var other = new Metrics("other-node", -1);
             var http = HttpClient.newHttpClient()) {
            metrics.record("quorum", "put", 30_000_000);
            metrics.increment("requests");
            metrics.gauge("buffered", 2);
            other.increment("requests");
            String text = http.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/metrics"))
                    .timeout(Duration.ofSeconds(5)).build(), HttpResponse.BodyHandlers.ofString()).body();
            assertTrue(text.contains("dynamo_quorum_duration_seconds_bucket"), text);
            assertTrue(text.contains("dynamo_quorum_duration_seconds_count"), text);
            assertTrue(text.contains("dynamo_requests_total"), text);
            assertTrue(text.contains("node=\"export-node\""), text);
            assertFalse(text.contains("other-node"), text);
            assertTrue(text.contains("le=\"0.3\""), text);
            assertTrue(text.contains("dynamo_buffered"), text);
        }
    }

    @Test void malformedInstrumentationCannotCreateNegativeDurationsOrBadNames() throws Exception {
        try (var metrics = new Metrics("validation", -1)) {
            assertThrows(IllegalArgumentException.class, () -> metrics.record("request", "get", -1));
            assertThrows(IllegalArgumentException.class, () -> metrics.record("arbitrary-key", "get", 1));
            assertThrows(IllegalArgumentException.class, () -> metrics.increment("request/key/123"));
            assertThrows(IllegalArgumentException.class, () -> metrics.gauge("hints", Double.NaN));
        }
    }
}
