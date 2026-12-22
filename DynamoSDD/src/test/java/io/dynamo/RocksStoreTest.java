package io.dynamo;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class RocksStoreTest {
    @TempDir Path temp;

    private VersionedValue version(String writer, long counter, String payload) {
        return new VersionedValue(payload.getBytes(StandardCharsets.UTF_8),
                VectorClock.empty().increment(writer, counter, counter, 10), counter, writer);
    }

    @Test void bufferedReadsAreImmediateButCrashDiscardsUnflushedWrites() throws Exception {
        try (Metrics metrics = new Metrics("buffer-test", -1)) {
            Store first = new RocksStore(temp, 16, metrics);
            first.write(0, "key", List.of(version("a", 1, "buffered")), false);
            assertEquals(1, first.bufferedCount());
            assertEquals("buffered", new String(first.read(0, "key").getFirst().value(), StandardCharsets.UTF_8));
            first.crash();
            try (Store reopened = new RocksStore(temp, 16, metrics)) {
                assertTrue(reopened.read(0, "key").isEmpty());
            }
        }
    }

    @Test void flushAndGracefulClosePersistPrimaryPartitionsIndependently() throws Exception {
        try (Metrics metrics = new Metrics("partition-test", -1)) {
            try (Store store = new RocksStore(temp, 16, metrics)) {
                store.write(0, "same", List.of(version("a", 1, "p0")), false);
                store.write(1, "same", List.of(version("b", 1, "p1")), false);
                assertEquals(1, store.scan(0).size());
                assertEquals("p0", new String(store.scan(0).get("same").getFirst().value(), StandardCharsets.UTF_8));
                assertEquals("p1", new String(store.scan(1).get("same").getFirst().value(), StandardCharsets.UTF_8));
                store.flush();
                assertEquals(0, store.bufferedCount());
            }
            try (Store reopened = new RocksStore(temp, 16, metrics)) {
                assertEquals(1, reopened.scan(0).size());
                assertEquals(1, reopened.scan(1).size());
            }
        }
    }

    @Test void durableWriteIncludesBufferedSiblingsAndSurvivesCrash() throws Exception {
        try (Metrics metrics = new Metrics("durable-test", -1)) {
            Store first = new RocksStore(temp, 16, metrics);
            first.write(2, "key", List.of(version("a", 1, "a")), false);
            first.write(2, "key", List.of(version("b", 1, "b")), true);
            assertEquals(0, first.bufferedCount());
            first.crash();
            try (Store reopened = new RocksStore(temp, 16, metrics)) {
                assertEquals(2, reopened.read(2, "key").size());
            }
        }
    }

    @Test void hintsAreVisibleOnReadsButExcludedFromPrimaryScans() throws Exception {
        try (Metrics metrics = new Metrics("hints-test", -1);
             Store store = new RocksStore(temp, 16, metrics)) {
            store.writeHint("failed-primary", 3, "key", List.of(version("a", 1, "hint")), false);
            assertEquals(1, store.read(3, "key").size());
            assertTrue(store.scan(3).isEmpty());
            assertEquals("failed-primary", store.hints().getFirst().target());
            store.flush();
            assertEquals(1, store.hints().size());
            assertEquals(1, store.read(3, "key").size());
            assertTrue(store.scan(3).isEmpty());
        }
    }

    @Test void deletingAnOldHintSnapshotPreservesConcurrentNewHint() throws Exception {
        try (Metrics metrics = new Metrics("hint-race-test", -1);
             Store store = new RocksStore(temp, 16, metrics)) {
            store.writeHint("primary", 4, "key", List.of(version("a", 1, "a")), true);
            Store.Hint delivered = store.hints().getFirst();
            store.writeHint("primary", 4, "key", List.of(version("b", 1, "b")), false);
            store.deleteHint(delivered);
            assertEquals(2, store.hints().getFirst().versions().size());
            store.deleteHint(store.hints().getFirst());
            assertTrue(store.hints().isEmpty());
            assertTrue(store.read(4, "key").isEmpty());
        }
    }

    @Test void primaryAndHintsForDifferentTargetsMergeCausallyOnRead() throws Exception {
        try (Metrics metrics = new Metrics("merge-test", -1);
             Store store = new RocksStore(temp, 16, metrics)) {
            store.write(1, "key", List.of(version("a", 1, "old")), true);
            store.writeHint("p1", 1, "key", List.of(version("a", 2, "new")), false);
            store.writeHint("p2", 1, "key", List.of(version("b", 1, "concurrent")), true);
            assertEquals(2, store.read(1, "key").size());
            assertEquals(2, store.hints().size());
        }
    }

    @Test void counterReservationsRemainMonotonicAcrossRestartAndIncomingHighCounters() throws Exception {
        try (Metrics metrics = new Metrics("counter-test", -1)) {
            long last;
            Store first = new RocksStore(temp, 16, metrics);
            long a = first.nextCounter("key", 0);
            long b = first.nextCounter("key", 50_000);
            assertTrue(b > 50_000 && b > a);
            last = first.nextCounter("other-key", b);
            first.crash();
            try (Store reopened = new RocksStore(temp, 16, metrics)) {
                assertTrue(reopened.nextCounter("key", 0) > last);
                assertThrows(IOException.class, () -> reopened.nextCounter("key", Long.MAX_VALUE));
            }
        }
    }

    @Test void metadataIsDurableAndDefensivelyCopied() throws Exception {
        try (Metrics metrics = new Metrics("metadata-test", -1)) {
            Store first = new RocksStore(temp, 16, metrics);
            byte[] bytes = {1, 2, 3};
            first.putMetadata("membership", bytes);
            bytes[0] = 42;
            first.crash();
            try (Store reopened = new RocksStore(temp, 16, metrics)) {
                assertArrayEquals(new byte[]{1, 2, 3}, reopened.getMetadata("membership"));
                assertNull(reopened.getMetadata("absent"));
            }
        }
    }

    @Test void concurrentFlushAndWritesNeverDropConcurrentSiblings() throws Exception {
        assertTimeoutPreemptively(Duration.ofSeconds(20), () -> {
            try (Metrics metrics = new Metrics("race-test", -1);
                 Store store = new RocksStore(temp, 16, metrics);
                 var workers = Executors.newFixedThreadPool(6)) {
                CountDownLatch start = new CountDownLatch(1);
                var futures = new ArrayList<java.util.concurrent.Future<?>>();
                for (int i = 0; i < 40; i++) {
                    int writer = i;
                    futures.add(workers.submit(() -> {
                        start.await();
                        store.write(0, "key", List.of(version("w" + writer, 1, "v" + writer)), writer % 7 == 0);
                        return null;
                    }));
                }
                futures.add(workers.submit(() -> {
                    start.await();
                    for (int i = 0; i < 40; i++) store.flush();
                    return null;
                }));
                start.countDown();
                for (var future : futures) future.get();
                store.flush();
                assertEquals(40, store.read(0, "key").size());
                assertEquals(0, store.bufferedCount());
            }
        });
    }

    @Test void abruptChildJvmConfirmsDurableSurvivalAndBufferedCrashWindow() throws Exception {
        for (String mode : List.of("durable", "buffered")) {
            Path database = temp.resolve(mode);
            Path nativeTemp = Files.createDirectories(temp.resolve(mode + "-native"));
            String java = Path.of(System.getProperty("java.home"), "bin",
                    System.getProperty("os.name").startsWith("Windows") ? "java.exe" : "java").toString();
            String classpath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
            Process process = new ProcessBuilder(java, "-Djava.io.tmpdir=" + nativeTemp, "-cp", classpath,
                    CrashProcess.class.getName(), database.toString(), mode).redirectErrorStream(true).start();
            assertTrue(process.waitFor(30, TimeUnit.SECONDS), "child JVM did not terminate");
            String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            assertEquals(0, process.exitValue(), output);
            assertTrue(output.contains("ACKNOWLEDGED"), output);
            try (Metrics metrics = new Metrics("recovery-test", -1);
                 Store reopened = new RocksStore(database, 16, metrics)) {
                assertEquals(mode.equals("durable") ? 1 : 0, reopened.read(3, "crash-key").size());
                assertTrue(reopened.nextCounter("crash-key", 0) > 1);
            }
        }
    }

    @Test void badPartitionsAndClosedStoresFailExplicitly() throws Exception {
        try (Metrics metrics = new Metrics("closed-test", -1)) {
            Store store = new RocksStore(temp, 16, metrics);
            assertThrows(IllegalArgumentException.class, () -> store.read(-1, "key"));
            assertThrows(IllegalArgumentException.class, () -> store.scan(16));
            store.close();
            store.close();
            assertThrows(IOException.class, () -> store.read(0, "key"));
        }
    }

    @Test void backgroundWritesUseASeparateStorageOperation() throws Exception {
        try (Metrics metrics = new Metrics("background-metrics", -1);
             Store store = new RocksStore(temp, 16, metrics)) {
            store.writeBackground(0, "repaired", List.of(version("a", 1, "repair")), true);
            store.writeBackground(0, "repaired", List.of(version("b", 1, "repair")), true);
            store.write(1, "client", List.of(version("a", 1, "client")), true);
            assertEquals(2, store.read(0, "repaired").size(), "background writes keep normal merge semantics");
            var storage = metrics.collect().stream().filter(metric -> metric.getName().equals("dynamo_storage_duration"))
                    .findFirst().orElseThrow().getHistogramData().getPoints();
            java.util.function.Function<String, Long> count = operation -> storage.stream()
                    .filter(point -> operation.equals(point.getAttributes().get(io.opentelemetry.api.common.AttributeKey.stringKey("operation"))))
                    .mapToLong(point -> point.getCount()).sum();
            assertEquals(2L, count.apply("background_write"));
            assertEquals(1L, count.apply("write"), "foreground storage SLI must exclude maintenance writes");
        }
    }

    @Test void storageEmitsCanonicalCountersGaugesAndRealOperationHistograms() throws Exception {
        try (Metrics metrics = new Metrics("storage-metrics", -1);
             Store store = new RocksStore(temp, 16, metrics)) {
            store.write(0, "buffered", List.of(version("a", 1, "ram")), false);
            store.write(1, "durable", List.of(version("a", 2, "disk")), true);
            store.writeHint("primary", 2, "hint", List.of(version("b", 1, "queued")), false);
            assertEquals(1, store.hints().size());
            assertEquals(1, store.read(0, "buffered").size());
            var samples = metrics.collect();
            for (String counter : List.of("dynamo_writes_durable", "dynamo_writes_buffered")) {
                var sample = samples.stream().filter(metric -> metric.getName().equals(counter)).findFirst().orElseThrow();
                assertTrue(sample.getLongSumData().getPoints().stream().mapToLong(point -> point.getValue()).sum() > 0);
            }
            assertEquals(2., samples.stream().filter(metric -> metric.getName().equals("dynamo_buffered"))
                    .findFirst().orElseThrow().getDoubleGaugeData().getPoints().iterator().next().getValue());
            assertEquals(1., samples.stream().filter(metric -> metric.getName().equals("dynamo_hints"))
                    .findFirst().orElseThrow().getDoubleGaugeData().getPoints().iterator().next().getValue());
            var storage = samples.stream().filter(metric -> metric.getName().equals("dynamo_storage_duration"))
                    .findFirst().orElseThrow().getHistogramData().getPoints();
            for (String operation : List.of("read", "write")) {
                var point = storage.stream().filter(data -> data.getAttributes().asMap().values().contains(operation))
                        .findFirst().orElseThrow();
                assertTrue(point.getCount() > 0); assertTrue(point.getSum() > 0);
            }
            var buffered = samples.stream().filter(metric -> metric.getName().equals("dynamo_buffer_duration"))
                    .findFirst().orElseThrow().getHistogramData().getPoints().iterator().next();
            assertTrue(buffered.getCount() > 0); assertTrue(buffered.getSum() > 0);
            assertTrue(buffered.getAttributes().asMap().values().contains("buffered_write"));
            assertFalse(samples.stream().anyMatch(metric -> List.of("dynamo_durable_writes", "dynamo_buffered_writes",
                    "dynamo_buffered_entries", "dynamo_hint_queue_depth").contains(metric.getName())));
        }
    }
}
