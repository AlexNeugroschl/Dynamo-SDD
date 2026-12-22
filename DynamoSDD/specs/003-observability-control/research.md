# Observability Research

- Decision: SDK 1.69.1/exporter 1.69.1-alpha, instance provider and test reader. Alpha exporter explicit. [SDK](https://opentelemetry.io/docs/languages/java/sdk/), [exporters](https://opentelemetry.io/docs/languages/java/exporters/).
- Decision: seconds buckets include every threshold; verify actual exposition names before rules. Estimated quantiles differ from sample percentiles. [Histograms](https://prometheus.io/docs/practices/histograms/).
- Decision: 1s scrape/evaluation/Grafana refresh; live visibility measured separately. [Prometheus](https://prometheus.io/docs/prometheus/latest/configuration/configuration/), [Grafana](https://grafana.com/docs/grafana/latest/administration/provisioning/).
- Decision: same-origin vanilla UI, base64/textContent; avoid frontend install/CORS.
- Decision: current-session installed skills, later optional workflow dispatches codex exec with checkpoints. Bundled workflow starts specify and gates reviews; resumption must not recreate 001. Automatic approval review retains sandbox; no bypass flags.
- Decision: external crash comparison and real workload percentiles, not fabricated metric claims. No unresolved clarifications.

