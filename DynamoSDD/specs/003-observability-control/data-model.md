# Canonical Operations Model

| Field | Constraint |
| --- | --- |
| Metric.node | Stable bounded-cardinality node ID |
| Metric.operation | Fixed operation/stage, no keys |
| Metric.duration | Nonnegative seconds/SLO buckets; no samples unverified |
| Metric.counter | Nonnegative monotonic events |
| Metric.gauge | Actual queue/depth/state |
| LatencyWindow.samples | Bounded trailing-60s foreground-only observations |
| Monitoring.scrapeInterval | 1s |
| Monitoring.evaluationInterval | 1s |
| Monitoring.dashboardRefresh | 1s matching Grafana minimum |
| Control.value | UTF-8/base64 input, bytes remain opaque |
| Control.context | Opaque prior read, reset on key change |
| Benchmark.samples | Actual attempts, warm-up excluded |
| Benchmark.thresholds | Numeric SLO limits; absent evidence unverified |
| Benchmark.environment | JVM/OS/nodes/workload/concurrency/time |
| Verification.exitCode | Nonzero on prerequisite/test/measurement failure |

dynamo_ metric prefix, duration seconds buckets/sum/count. SDK/listeners close per node.

