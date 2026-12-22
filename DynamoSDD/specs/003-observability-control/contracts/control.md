# Control/Monitoring Contracts

GET /, /app.js, /style.css serve static page with correct MIME. Same-origin fetch /v1/kv and /admin/*. Display all siblings, merge with combined context, UTF-8/base64, safe textContent. Key change resets context; finally restores disabled controls. Grafana URL configured.

Metrics: separate port /metrics via OTel PrometheusHttpServer; negative disables listener for tests. Histograms dynamo_{request,storage,buffer,routing,coordination,quorum,ring,reconciliation,ui}_duration_seconds; counters dynamo_writes_durable/writes_buffered/quorum_timeouts/divergent_versions/requests/repair_keys/background_errors/background_throttled/gossip_bytes. Gauges hints/buffered/out_of_sync, node/operation labels.

verify.ps1 resolves own root, sets process-only feature context, checks prerequisites/task syntax then mvn verify; failure exits nonzero. cluster.ps1 start/stop/status manages recorded workspace-local node PIDs, verifies command line/executable before stop, launches hidden on Windows, never wipes data. benchmark.ps1 runs measured Java tool and propagates exit code. JSON reports workload/environment/samples/percentiles/errors and per-SLO pass/fail/unverified. Missing Docker explicitly leaves live monitoring pending.

