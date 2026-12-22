# Dynamo-SDD

A Dynamo-style replicated key-value store (consistent hashing, sloppy quorum, vector clocks, hinted handoff, Merkle anti-entropy, gossip membership) built spec-first with GitHub Spec Kit. Java 21+, RocksDB, OpenTelemetry → Prometheus → Grafana.

- Architecture and SLO baseline: `../SDD Dynamo Spec.md`
- Constitution: `.specify/memory/constitution.md`
- Features: `specs/001-core-kv-quorum`, `specs/002-cluster-recovery`, `specs/003-observability-control`
- Measured results and open gaps: `specs/validation.md`

All commands run from this directory (`DynamoSDD/`) in PowerShell. Prerequisites: JDK 21+ and Maven on `PATH`; Docker Desktop (Linux containers) only for the container stack and live monitoring.

## Build and test

```powershell
mvn verify                      # unit, multi-node HTTP, crash and recovery tests; builds target/dynamo.jar
```

## Run

Native four-node cluster (ports 8081–8084, metrics 9461–9464):

```powershell
powershell -File scripts/cluster.ps1 start -Build
powershell -File scripts/cluster.ps1 status
powershell -File scripts/cluster.ps1 stop
```

Container stack (four nodes + Prometheus + Grafana); see `deploy/README.md`:

```powershell
mvn verify
docker compose -f deploy/compose.yaml up --build -d
docker compose -f deploy/compose.yaml down          # data volumes are kept
```

- Control console: <http://localhost:8081/>
- Prometheus targets: <http://localhost:9090/targets>
- Grafana dashboard: <http://localhost:3000/d/dynamo/dynamo-cluster>

## Measure

```powershell
powershell -File scripts/benchmark.ps1                       # -> target/benchmark.json, nonzero exit on a failed SLO
powershell -File scripts/visibility.ps1                      # needs the container stack -> target/visibility.json
```

`benchmark.ps1` starts four real HTTP/RocksDB nodes in one JVM and runs these phases: warmup, normal load, one-primary-down, restart and recovery under load, control-console API actions, and an abrupt all-node crash (strict durability). It writes every SLO check with status `PASS`, `FAIL` or `UNVERIFIED`, plus the evidence for each. It is development evidence from one machine, not production certification.

`visibility.ps1` measures the time from a real request to the increased counter appearing in Prometheus and in a Grafana data-source query (target under 3 s).

## Verify

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/verify.ps1                  # artifacts + mvn verify
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/verify.ps1 -RequireComplete # also fails on any open task
```

`verify.ps1` runs the Spec Kit prerequisite checks for every feature and confirms the design artifacts exist. It also checks that no placeholders remain, that tasks are well-formed and every data-model field is cited by an implementing task, and that checklists are complete. It then runs Maven. It does not certify SLOs; for that, see the measurement scripts.

## Spec Kit automation

Spec Kit 1.5.1 is installed with two agent integrations: Codex (`.agents/skills`, the current default) and Claude Code (`.claude/skills`). The commands are the same in both:

`/speckit-specify` → `/speckit-clarify` → `/speckit-plan` → `/speckit-tasks` → `/speckit-analyze` → `/speckit-implement` → `/speckit-converge`

- **Claude Code:** open this repository and invoke the skills, for example `/speckit-implement`. Spec Kit scripts use `$env:SPECIFY_FEATURE_DIRECTORY` (for example `specs/002-cluster-recovery`) to pick the feature.
- **Codex:** the `dynamo-resume` workflow runs analyze → implement → converge, then `verify.ps1 -RequireComplete`. See `.specify/workflows/dynamo-resume/README.md`.
- To make Claude Code the default integration for `specify` workflows: `specify integration use claude`.
