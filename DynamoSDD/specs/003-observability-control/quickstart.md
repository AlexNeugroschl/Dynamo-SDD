# Operations Validation

Run powershell -NoProfile -ExecutionPolicy Bypass -File scripts/verify.ps1 from any directory. Start scripts/cluster.ps1 start, visit http://localhost:8081/, read/write/merge/admin, inspect http://localhost:9461/metrics.
With Docker running, launch the documented Compose stack (docker compose -f deploy/compose.yaml up --build -d) and inspect the provisioned Grafana dashboard. Then measure visibility lag with powershell -File scripts/visibility.ps1: it times a real request until the counter increase appears in Prometheus and in Grafana /api/ds/query, writes target/visibility.json, and exits nonzero above 3 s. Results are recorded in specs/validation.md. Without Docker, visibility stays pending.
scripts/benchmark.ps1 records actual percentiles/completion/environment and fails thresholds nonzero.
Faster future prompt: execute specify -> clarify only if necessary -> plan -> tasks -> analyze -> implement -> converge; choose routine details, fix tests, pause only for real blockers. Parallel [P] work follows settled contracts.

