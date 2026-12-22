# Validation Record

This file records measured evidence for features 001–003 against the SLOs in `../SDD Dynamo Spec.md` and each feature's success criteria. Every number below comes from an actual run. Rerun the commands in `README.md` to reproduce them.

**Last full validation:** 2026-12-22.

## Environment

| Item | Value |
|---|---|
| OS / CPU | Windows 11 (10.0.26300), 24 logical processors |
| Java (native runs) | Oracle Java 25.0.4.1 (bytecode target 21) |
| Java (container image) | `eclipse-temurin:21.0.13.1_2-jre-jammy` on Docker Desktop 29.2.1 |
| Storage | Local NVMe. A raw 300-byte write + fsync has p99.9 of 1.3 ms (append) and 1.0 ms (preallocated) |
| Topology | Benchmark: 4 nodes in one JVM over loopback HTTP. Compose: 4 containers, plus Prometheus 3.5.0 and Grafana 12.0.2 |
| Workload | N=3, R=2, W=2, Q=256, 128-byte values, concurrency 4, 200 warmup ops, 2,000 measured ops per phase, request timeout 180 ms, RPC timeout 80 ms |

## Automated tests

`mvn verify`: **49 tests, 0 failures, 0 errors**. The tests cover:
- Model: vector clocks, ring, sibling and LWW handling, truncation.
- RocksDB storage: column-family isolation, buffering, concurrent flush versus writes, abrupt child-JVM crash, separate background-write SLI.
- Multi-node HTTP: quorum, substitution, deadlines, late-response read repair.
- Recovery: durable hints, lost-hint recovery, interrupted and replayed transfers, seed discovery, membership persistence.
- Metrics export and admission.
- Every shipped config file loads.

In one full run, `ClusterTest` took 269 s instead of its usual 1–2 s. Two later reruns took 1.7 s and 2.1 s, so the cause was not found and it did not recur.

## SLO results (`scripts/benchmark.ps1`)

All figures below come from three consecutive runs on the final code: `target/benchmark-final-{a,b,c}.json`, with `target/benchmark.json` equal to run c.

How to read the numbers:
- End-to-end, console and recovery figures are exact nearest-rank percentiles of client samples.
- Component figures are the upper bound of the OpenTelemetry histogram bucket that contains p99.9. That bound is conservative.
- With 1,000 samples per operation, p99.9 is the second-highest sample, so tails vary from run to run.
- Two unrelated hung `java.exe -version` processes were using about 1.3 CPU cores throughout these runs.

| SLO (source) | Limit | Normal: a / b / c | One node down: a / b / c | Status |
|---|---|---|---|---|
| End-to-end PUT p99.9 (SC-001) | 300 ms | 14.3 / 13.0 / 15.5 ms | 12.4 / 21.2 / 12.1 ms | PASS ×3 |
| End-to-end GET p99.9 (SC-001) | 300 ms | 14.4 / 14.0 / 11.4 ms | 11.9 / 20.4 / 11.3 ms | PASS ×3 |
| Coordinator request handling p99.9 (SC-001) | 200 ms | ≤15 / ≤15 / ≤15 ms | ≤15 / ≤20 / ≤10 ms | PASS ×3 |
| Coordination p99.9 | 200 ms | ≤15 / ≤15 / ≤15 ms | ≤10 / ≤20 / ≤10 ms | PASS ×3 |
| Per-hop routing p99.9 (SC-001) | 50 ms | ≤0.5 ms (all runs) | ≤0.5 ms (all runs) | PASS ×3 |
| Quorum round-trip p99.9 (SC-002) | 100 ms | ≤15 / ≤15 / ≤15 ms | ≤10 / ≤20 / ≤10 ms | PASS ×3 |
| Completion without timeout (SC-002) | ≥99.9% | 100% (all runs) | 100% (all runs) | PASS ×3 |
| Local storage read/write p99.9 (SC-003) | 50 ms | ≤15 / ≤10 / ≤15 ms | ≤10 ms (all runs) | PASS ×3 |
| Buffered write p99.9 (SC-003) | 15 ms | **10–15** / ≤2.5 / ≤5 ms | ≤2.5 ms (all runs) | PASS ×2, UNVERIFIED ×1 (see below) |
| Ring lookup p99.9 (SC-004) | 5 ms | ≤0.5 ms | ≤1 ms | PASS ×3 |
| Reconciliation p99.9 (SC-004) | 30 ms | ≤2.5 ms | ≤0.5 ms | PASS ×3 |
| Key / request distribution deviation (SC-005) | 15% | 6.8% / 6.8% (all runs) | – | PASS ×3 |
| Failure detection per failed RPC p99.9 | 100 ms | – | ≤20 / ≤15 / ≤15 ms (n=59 / 64 / 67) | PASS ×3 |

| Recovery, durability and operations | Limit | Measured (runs a / b / c) | Status |
|---|---|---|---|
| Foreground p99.9 during background convergence | 300 ms | 12.4 / 14.8 / 15.0 ms, over 11,298 / 12,460 / 11,996 ops, 100% completion | PASS ×3 |
| Restarted replica converges without client repair (002 SC-001) | functional | 1,000 queued hints drained and all 1,000 fault-phase keys present after 3.75 / 4.30 / 4.09 s | PASS ×3 |
| Silent drops of acknowledged durable writes (001 SC-003) | 0 | 0 of 500 in each run. Strict mode (`REQUIRE_DURABLE_IN_W`), all 4 nodes crashed abruptly, 329 / 257 / 242 buffered entries discarded | PASS ×3 |
| Control console action p99.9 (003 SC-003) | 3 s | 5.1 / 5.6 / 7.0 ms (1,000 actions each, 0 failures) | PASS ×3 |
| Metrics visibility lag (003 SC-002) | 3 s | Prometheus max 0.98 s, Grafana max 1.02 s (20 trials, live stack) | PASS |

**The buffered-write margin is the tightest.** In run a, buffered-write p99.9 landed in the 10–15 ms bucket. The limit is 15 ms, so that run cannot decide the check, and the benchmark reports it as UNVERIFIED rather than PASS. Runs b and c measured ≤2.5 ms and ≤5 ms. The isolated store probe measured 0.49 ms, against 74 ms before the fixes.

The buffered path is pure memory work, so the rare 10–15 ms tail comes from the environment: four nodes share one JVM's garbage collector and one machine's CPU. A production node runs alone in its own JVM. Still, the 15 ms budget has the least headroom of any SLO on this hardware.

## Live deployment (`deploy/compose.yaml`, `scripts/visibility.ps1`)

- All 4 containers run. Prometheus shows 4/4 targets UP. 400 of 400 PUT/GET requests across the nodes succeeded.
- `promtool check rules` reports success (17 rules). All recording rules have health `ok`, and the request, storage, load-deviation and completion series are populated.
- Grafana has the "Dynamo cluster" dashboard provisioned: 14 panels, 1 s refresh. The console page returns 200.
- Visibility lag per trial is in `target/visibility.json`. Lag is bounded by the 1 s scrape interval: per-trial values range from 0.05 s to 1.02 s.

## Defects found and fixed during validation

1. **Storage tail latency.** Before: storage p99.9 was 0.1–0.2 s, buffered writes 0.1–0.15 s, and quorum 0.15 s, so the benchmark failed.
   - Partition column families were created lazily. Each creation took 60–100 ms and blocked every writer behind the database mutex. All partition families are now created in one step when the store opens.
   - The buffer flush synced each key to disk separately while holding the per-key memory lock. One flush took 3.3 s and blocked buffered writes and reads.
   - The flush is now a single batch followed by one sync, and is ordered by a separate per-stripe disk lock. The memory lock is never held during a sync. Durable writes become visible in memory first, sync outside the memory lock, and are rolled back if the write fails.
   - The flush also now runs on its own thread instead of the timer thread used for quorum deadlines and read repair.
2. **Hint delivery throughput.** Background delivery sent one hint per 200 ms tick, so a backlog of about 1,000 hints needed over a minute. It now delivers within a bounded 60 ms slice per tick, and checks foreground admission before every hint.
3. **Container deployment never started.** The `grafanaUrl` in `deploy/nodes/*.json` includes a dashboard path, but config validation accepted only bare origins, so every container crash-looped. Grafana links may now include a path; peer and seed URLs must still be bare origins. `NodeConfigTest` now loads every shipped config.
4. **Compose build race.** All 4 node services built the same image tag in parallel, and the builds collided. Now only `n1` builds it; `n2`–`n4` reuse it with `pull_policy: never`.
5. **Background I/O mixed into foreground SLIs.** These writes used to be recorded under the same `storage/write` label as client writes: hint delivery, Merkle repair, transfer imports and read-repair writes. They now use `background_write` / `background_buffered_write` labels, and a test covers this.
6. **Unmeasured SLOs.** Five checks had been reported as UNVERIFIED:
   - failure detection: a new `dynamo_failure_detection_duration` histogram, with a recording rule;
   - console actions;
   - convergence under load;
   - crash durability;
   - visibility.

   The benchmark now measures the first four, and `scripts/visibility.ps1` measures visibility. Histogram buckets at 40 ms and 90 ms were added so checks close to the 50 ms and 100 ms limits can be decided.

## Scope limits (what this evidence does not show)

- This is single-machine development evidence. The benchmark runs all 4 nodes in one JVM over loopback, so there is no real network latency, loss or partitioning. It is not production SLO certification.
- The in-benchmark crash discards each node's in-memory buffer and closes RocksDB. That is equivalent to killing the process: OS-cached WAL data survives. It does not simulate power loss. `RocksStoreTest.abruptChildJvmConfirmsDurableSurvivalAndBufferedCrashWindow` covers a real killed child JVM.
- In the default `ANY_W` mode, a write can be acknowledged by W buffered replicas before the designated durable replica finishes. An all-replica crash inside the 100 ms flush window can therefore lose it. The spec accepts this crash window ("mitigated—not eliminated"), and `buffered_entries_lost` tracks it. The zero-drop result applies to `REQUIRE_DURABLE_IN_W`.
- Console timing covers the same-origin API calls the console makes. It does not include browser rendering or JavaScript time.
- Under light, sequential traffic, Prometheus `histogram_quantile` estimates for containerized request p99.9 were 50–100 ms. These are interpolated within histogram buckets from few samples, and are not comparable to the exact client percentiles above.
