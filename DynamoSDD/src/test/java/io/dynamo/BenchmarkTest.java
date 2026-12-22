package io.dynamo;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

class BenchmarkTest {
    @Test void nearestRankUsesTailSampleAndDoesNotMutateInput() {
        long[] samples = {40, 10, 30, 20};
        assertEquals(20, Benchmark.percentile(samples, .5));
        assertEquals(40, Benchmark.percentile(samples, .999));
        assertArrayEquals(new long[]{40, 10, 30, 20}, samples);
        assertThrows(IllegalArgumentException.class, () -> Benchmark.percentile(new long[0], .999));
        assertThrows(IllegalArgumentException.class, () -> Benchmark.percentile(samples, 1.1));
    }

    @Test void measuredThresholdsFailAtBoundaryAndMissingEvidenceIsUnverified() {
        assertEquals("PASS", Benchmark.upperLimit(299., 300., "exact samples").status());
        assertEquals("FAIL", Benchmark.upperLimit(300., 300., "exact samples").status());
        assertEquals("FAIL", Benchmark.upperLimit(301., 300., "exact samples").status());
        assertEquals("UNVERIFIED", Benchmark.upperLimit(null, 300., "no samples").status());
        assertEquals("UNVERIFIED", Benchmark.upperLimit(Double.NaN, 300., "no samples").status());
    }

    @Test void histogramIntervalsDoNotClaimPrecisePercentiles() {
        assertEquals("PASS", Benchmark.bucketLimit(.01, .015, .05).status());
        assertEquals("FAIL", Benchmark.bucketLimit(.05, .075, .05).status());
        assertEquals("UNVERIFIED", Benchmark.bucketLimit(.03, .05, .05).status());
        assertEquals("FAIL", Benchmark.bucketLimit(3., Double.POSITIVE_INFINITY, .3).status());
    }
}
