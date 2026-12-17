# Dynamo-SDD Constitution

## Core Principles

### I. Spec-Driven Development & Design Traceability
Every component, interface, and implementation task MUST trace directly to [SDD Dynamo Spec.md](../../../SDD%20Dynamo%20Spec.md) and follow the `spec-kit` lifecycle (`constitution` -> `specify` -> `plan` -> `tasks` -> `implement`). Design decisions, system diagrams (when produced, exported in both `.xml` and `.jpg`), and Devil's Advocate tradeoff analyses MUST be captured in specifications and plans before production code is written.

### II. Always-Writable Availability & Sloppy Quorum Consistency
The system MUST prioritize write availability and eventual consistency over single-copy linearizability:
- **Data Model**: Single-key operations on opaque byte-array values under 1 MB, with string keys hashed via MD5 into a 128-bit identifier space and no cross-key ACID isolation guarantees.
- **Sloppy Quorum**: Configurable `(N, R, W)` per instance, defaulting to `(3, 2, 2)` so `R + W > N`. Writes and reads target the first `N` healthy distinct physical nodes in the key's preference list, walking past temporarily unreachable nodes.
- **Versioning & Reconciliation**: Every version MUST carry a vector clock of `(node, counter, last_updated)` entries. Coordinators increment their own entry on `put`. Server-side syntactic reconciliation automatically discards causal ancestors; concurrent branches MUST be returned to the client as leaf versions plus a combined opaque context for semantic reconciliation (with an optional configurable Last-Write-Wins fallback). Vector clocks MUST enforce bounded growth via oldest-entry eviction at the configured threshold (default: 10 entries).

### III. Decentralized Fault Tolerance & Partition-Isolated Storage
All Dynamo nodes MUST operate symmetrically with zero single points of failure:
- **Consistent Hashing (Strategy 3)**: The 128-bit MD5 ring is divided into `Q` equal-sized fixed partitions with `Q/S` tokens per physical node. Node join/leave redistributes tokens evenly and uses offer-and-confirm partition transfers; preference lists walk clockwise skipping duplicate physical hosts.
- **Gossip Membership & Seed Nodes**: Explicit admin-driven `join` and `remove` commands are persisted as timestamped membership history, reconciled every 1 second with a random peer, and anchored by designated seed nodes to prevent logical ring splits.
- **Failure Handling & Anti-Entropy**: Failure detection MUST remain purely local (no global failure state). Temporary failures are handled by hinted handoff stored in an isolated local hint namespace and deleted only after confirmed delivery. Permanent divergence is repaired by per-partition Merkle trees exchanging root hashes and syncing differing branches.
- **Pluggable Partition-Isolated Persistence**: Storage MUST sit behind a pluggable persistence interface backed by RocksDB, isolating primary partitions into distinct logical units/files and separating the hinted handoff store. Reads check the in-memory write buffer before RocksDB; coordinators MUST designate 1 of `N` replicas to perform a synchronous durable write to disk while returning once `W` replicas acknowledge.

### IV. Tail-Latency SLA Discipline (p99.9) & Admission Control
Performance MUST be engineered and evaluated at the **99.9th percentile (`p99.9`)** rather than mean or median, targeting an end-to-end client SLA under `300ms` at `p99.9`:
- **Staged Event-Driven Pipeline**: Network I/O and message routing MUST be decoupled from storage and coordination worker pools (SEDA-style staging).
- **Coordination Optimizations**: Nodes MUST use zero-hop routing via local membership tables, forward requests when outside the top `N`, prefer the fastest responder from the preceding read (encoded in context) as the write coordinator, and perform asynchronous read repair after returning to the client.
- **Background Task Admission Control**: Each node MUST monitor trailing 60-second foreground `p99` storage latency and dynamically throttle background time slices (hinted handoff, Merkle anti-entropy, partition transfers) whenever foreground SLAs are threatened.

### V. Observability-First & Operable Control Plane
Observability and cluster control are mandatory system components:
- **OpenTelemetry -> Prometheus -> Grafana Pipeline**: Every node MUST emit OpenTelemetry metrics for read/write latencies, RocksDB operation latencies, per-node request counts, hinted handoff queue depth, and divergent version counts. Prometheus MUST scrape component SLIs and compute rolling `p99.9` latencies and load imbalance ratios (fraction of nodes deviating >15% from cluster mean). Grafana MUST visualize system health, `p99.9` vs. average latencies, ring load balance, and background sync activity.
- **Monitoring & Control UI**: A web-based Control UI MUST allow operators/clients to issue `get` and `put` requests, inspect and merge divergent sibling versions, execute explicit `node join` and `node remove` membership commands, and access embedded or linked Grafana dashboards.

### VI. Test-First Verification & Failure-Mode Rigor
Every feature specification and implementation plan MUST include verifiable tests covering normal operation, quorum edge cases, and the documented Devil's Advocate tradeoffs:
- Vector clock truncation anomalies (false concurrency after 10-entry eviction).
- Buffered write crash windows vs. 1-of-`N` synchronous durable write guarantees.
- Lost hinted replicas on permanent substitute failure and subsequent Merkle tree recovery.
- Coordinated Strategy 3 token reassignment and partition handoff during node join/leave.
- Full-membership 1-second gossip overhead and load balance within 15% of cluster mean.
No feature or component slice is complete until automated unit, integration, and fault-injection tests verify both functional invariants and SLI instrumentation.

## Technical & Architectural Constraints

### Technology Stack & Scope Boundaries
- **Core Language**: Java for Dynamo storage nodes, request coordination, ring membership, failure handling, and anti-entropy services.
- **External API**: HTTP endpoints for `get(key)` and `put(key, context, object)`.
- **Storage Engine**: RocksDB via a pluggable storage SPI (`primary partitions` + separate `hinted handoff store` + `in-memory write buffer`).
- **Observability & UI Stack**: OpenTelemetry instrumentation, Prometheus metrics scraping/aggregation, Grafana dashboards, and an HTTP-accessible Control UI.
- **Environment Assumption**: Trusted internal network deployment (authentication and authorization are explicitly out of scope).

### Component SLI & SLO Targets

| Component | Key SLIs | Mandatory SLO (`p99.9` unless noted) |
|---|---|---|
| End-to-End Client SLA | Request latency from client `get`/`put` | `< 300ms` at `p99.9` |
| Monitoring & Control UI | Metrics visibility lag; UI control response time | Metrics lag `< 3s`; UI actions `< 3s` at `p99.9` |
| Data Storage (RocksDB) | Local read/write latency; durable vs. buffered crash drops | Local R/W `< 50ms` (`< 15ms` buffered) at `p99.9`; zero silent drops on durable writes; crash-lost buffered writes tracked |
| Message Handling & Coordination | Per-hop routing overhead; end-to-end node handling | Per-hop overhead `< 50ms`; end-to-end handling `< 200ms` at `p99.9` |
| Failure Detection & Anti-Entropy | RPC failure timeout; hint delivery lag; out-of-sync keys | Failure timeout `< 100ms`; background convergence without breaching foreground SLOs |
| Virtual Nodes & Ring Membership | Ring/preference-list lookup; per-node request load skew | Lookup `< 5ms` at `p99.9`; steady-state load within `15%` of cluster mean |
| Replication & Sloppy Quorum | Quorum round-trip (`W` writes / `R` reads); timeout rate | Quorum RTT `< 100ms` at `p99.9`; `99.9%` completion without timeout |
| Consistency & Versioning | Vector clock comparison & syntactic reconciliation time | Reconciliation `< 30ms` at `p99.9` |

## Development Workflow & Quality Gates

- **Spec-Kit Execution Flow**: All work inside `DynamoSDD/` MUST progress through `/speckit.specify` -> `/speckit.plan` -> `/speckit.tasks` -> `/speckit.implement`.
- **Mandatory Constitution Check Gate**: Every `plan.md` MUST verify alignment with Principles I–VI, Java/HTTP/RocksDB/OTel stack constraints, and component SLO budgets before Phase 0 research and again after Phase 1 design. Any deviation MUST be explicitly justified in the plan's `Complexity Tracking` table.
- **Modular Boundaries**: Transport/SEDA staging, ring membership/gossip, replication/quorum state machines, vector clock versioning, RocksDB storage SPI, hinted handoff/Merkle sync, and OpenTelemetry/Control UI MUST remain cleanly decoupled so each layer can be unit- and integration-tested independently.
- **Deliverable Hygiene**: All design docs, specs, plans, diagrams (`.xml` + `.jpg` if created), source code, observability configs, and tests MUST be committed cleanly to the repository for submission under the course SDD directory.

## Governance

- This constitution supersedes ad-hoc implementation choices, shortcuts, and unreviewed architectural deviations across `DynamoSDD`.
- Amendments require updating `.specify/memory/constitution.md`, incrementing the semantic version (`MAJOR` for incompatible principle/SLO removals or redefinitions, `MINOR` for new principles or expanded constraints, `PATCH` for clarifications), updating `Last Amended`, and re-validating open `specs/` and `plan.md` Constitution Checks against [SDD Dynamo Spec.md](../../../SDD%20Dynamo%20Spec.md).

**Version**: 1.0.0 | **Ratified**: 2026-12-17 | **Last Amended**: 2026-12-17
