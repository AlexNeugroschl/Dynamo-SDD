# Run and observe Dynamo

Run these commands from `DynamoSDD/`. Build the executable JAR before building its container:

```powershell
mvn verify
docker compose -f deploy/compose.yaml up --build -d
```

The full Compose stack starts four independent Java/RocksDB nodes, Prometheus, and Grafana. Visit the control console at <http://localhost:8081/>, Prometheus at <http://localhost:9090/targets>, and the provisioned dashboard at <http://localhost:3000/d/dynamo/dynamo-cluster>. Node HTTP ports are 8081–8084; their OpenTelemetry Prometheus endpoints are 9461–9464. The image uses the same packaged application as native execution. Each node has its own persistent data volume.

If the native PowerShell cluster is already running, start **only** monitoring instead:

```powershell
docker compose -f deploy/compose.monitoring.yaml up -d
```

This configuration scrapes the host's metrics ports through `host.docker.internal`. The two Compose stacks use the same published monitoring ports: run one at a time. Stop the relevant stack with the same `-f` argument and `down`; data volumes are retained. Docker Desktop must be running and configured for Linux containers.

## Verification

Prometheus scrapes and evaluates recording rules every second; Grafana refreshes every second. A healthy `/targets` page must show four `UP` targets. Send real reads/writes, then check request/coordination/storage/quorum series, durable and buffered writes, divergent versions, hints, and recovery. Empty latency series means no observations. Histogram p99.9 is estimated; the client benchmark measures actual sample percentiles independently. Load skew is based on ingress request rates, and the skew recording rule emits no result without traffic.

To check configuration with the pinned image when Docker is available:

```powershell
docker compose -f deploy/compose.yaml config --quiet
docker compose -f deploy/compose.yaml run --rm --no-deps --entrypoint promtool prometheus check config /etc/prometheus/prometheus.yml
docker compose -f deploy/compose.yaml run --rm --no-deps --entrypoint promtool prometheus check rules /etc/prometheus/rules.yml
```

The one-second settings support the visibility target; they do not prove that an actual deployment meets it. With the stack running, `powershell -File scripts/visibility.ps1` measures the elapsed time from a real request to the increased counter in Prometheus and in Grafana's data-source query API (target `<3s`), writing `target/visibility.json`; latest results are in `specs/validation.md`. When Docker is unavailable, native SDK/export tests can pass while live dashboard/visibility validation remains pending.

## Sources and pinned versions

- [OpenTelemetry Java SDK](https://opentelemetry.io/docs/languages/java/sdk/): SDK/testing `1.69.1`, Prometheus exporter `1.69.1-alpha`. SDK is stable; the official exporter artifact is alpha.
- [Prometheus 3.5.0 release](https://github.com/prometheus/prometheus/releases/tag/v3.5.0): image `prom/prometheus:v3.5.0`.
- [Prometheus configuration](https://prometheus.io/docs/prometheus/latest/configuration/configuration/) and [quantile calculations](https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile).
- [Grafana 12.0.2 Docker distribution](https://grafana.com/grafana/download/12.0.2?edition=oss&platform=docker): image `grafana/grafana:12.0.2`; [provisioning](https://grafana.com/docs/grafana/latest/administration/provisioning/).
- [Eclipse Temurin official image tags](https://hub.docker.com/_/eclipse-temurin/tags?name=21): image `eclipse-temurin:21.0.13.1_2-jre-jammy`.

The pins make deployment repeatable; they are selected available releases rather than a claim of newest versions. Core nodes and the console assume the trusted internal network required by the constitution.
