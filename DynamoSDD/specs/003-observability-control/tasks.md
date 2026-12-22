# Tasks: Observability, Control and Reproducible Validation

## Phase 1: Setup

- [X] T001 Verify pinned OTel/Prometheus dependencies in pom.xml (FR-001).

## Phase 2: Foundation

- [X] T002 [P] Write SDK/export/window tests in src/test/java/io/dynamo/MetricsTest.java before implementation (FR-001/008; SC-001).

## Phase 3: US1 Monitoring

Independent test: operations/faults emit actual SDK records and exported histogram series; configurations use required cadence.

- [X] T003 [P] [US1] Implement Metrics.java in src/main/java/io/dynamo, citing data-model.md Metric.node, Metric.operation, Metric.duration, Metric.counter, Metric.gauge, LatencyWindow.samples (FR-001; SC-001).
- [X] T004 [P] [US1] Implement deploy/prometheus.yml and deploy/rules.yml, citing data-model.md Monitoring.scrapeInterval and Monitoring.evaluationInterval (FR-002).
- [X] T005 [P] [US1] Provision Grafana dashboard/data source in deploy/grafana, citing data-model.md Monitoring.dashboardRefresh (FR-003).
- [X] T006 [US1] Add metrics/export/config and crash-loss evidence checks in src/test/java/io/dynamo/MetricsTest.java and RocksStoreTest.java (FR-001/002/003/008; SC-001/002).

## Phase 4: US2 Control UI

Independent test: same-origin page serves, corresponding API merge/admin works, arbitrary strings are text.

- [X] T007 [P] [US2] Implement src/main/resources/web/index.html, app.js and style.css, citing data-model.md Control.value and Control.context (FR-004; SC-003).
- [X] T008 [US2] Serve page/Grafana config and verify UI/API contracts in src/main/java/io/dynamo/DynamoNode.java and src/test/java/io/dynamo/ClusterTest.java (FR-004/008; SC-003).

## Phase 5: US3 Repeatability

Independent test: verify fails on missing prereqs/tests, measured load records actual samples and thresholds.

- [X] T009 [P] [US3] Implement config/*.json, deploy/Dockerfile, deploy/compose.yaml and scripts/cluster.ps1 (FR-005; SC-004).
- [X] T010 [P] [US3] Implement src/main/java/io/dynamo/Benchmark.java and scripts/benchmark.ps1, citing data-model.md Benchmark.samples, Benchmark.thresholds, Benchmark.environment (FR-006; SC-005).
- [X] T011 [P] [US3] Implement scripts/verify.ps1 and Spec Kit automation documentation in README.md, citing data-model.md Verification.exitCode (FR-005/007; SC-004).
- [X] T012 [US3] Run measured normal/fault workload and record actual results/required user actions in specs/validation.md (FR-006/007/008; SC-003/005).

## Phase 6: Completion

- [X] T013 Verify live Prometheus/Grafana visibility and dashboards when Docker available; record pending blocker in specs/validation.md otherwise (FR-002/003/008; SC-002).
- [X] T014 Run full Spec Kit analysis/convergence and automated verification; update progress honestly in specs/validation.md (FR-007/008; SC-001..005).

## Dependencies and Parallelism

OTel model/export tests and pure UI/config files can parallel core transport/storage after contracts. T008 requires 001 HTTP and 002 admin. T010/T012 require runnable cluster. T013 requires Docker daemon and must stay pending if unavailable. Tests first; separate-file [P] work only. Monitoring MVP is intermediate, full source scope remains required.


## Phase 7: Convergence

- [X] T015 Record background storage writes (hint delivery, Merkle repair, transfer import) under a distinct background_write operation in src/main/java/io/dynamo/RocksStore.java, Store.java, BackgroundService.java and DynamoNode.java, with a test in src/test/java/io/dynamo/RocksStoreTest.java, per FR-001 (partial)
- [X] T016 Document scripts/visibility.ps1 live visibility measurement and its evidence location in specs/003-observability-control/quickstart.md per plan: Structure and Design (partial)
