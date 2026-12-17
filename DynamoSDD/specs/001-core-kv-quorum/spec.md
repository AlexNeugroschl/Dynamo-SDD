# Feature Specification: Core Dynamo Key-Value Store & Sloppy Quorum Replication

**Feature Branch**: `001-core-kv-quorum`

**Created**: 2026-12-17

**Status**: Draft

**Input**: User description: "Build the core Amazon Dynamo key-value node and cluster replication layer from SDD Dynamo Spec.md: single-key HTTP get(key) and put(key, context, object) operations on opaque values under 1 MB hashed with 128-bit MD5, Strategy 3 consistent hashing with Q equal-sized fixed partitions and distinct-host clockwise preference lists, configurable (N, R, W) sloppy quorum defaulting to (3, 2, 2), vector clock versioning with server-side syntactic reconciliation, client-side semantic conflict return (with optional LWW fallback) and 10-entry truncation, and partition-isolated persistent storage with an in-memory write buffer and 1-of-N synchronous durable writes meeting the <300ms p99.9 end-to-end SLA."

## Clarifications

### Session 2026-12-17

- Q: When `put` designates 1 of `N` replicas to perform a synchronous durable disk write, must the client wait for that durable replica to be among the `W` acknowledgments? → A: Configurable per instance, defaulting to returning as soon as any `W` replicas acknowledge (with an optional strict mode requiring the durable replica's acknowledgment inside `W`).
- Q: What should `get(key)` return when no version of a key exists on the responding `R` replicas, and should `put` allow empty 0-byte values? → A: `get` returns a Not Found result when no version exists; `put` allows 0-byte values while rejecting empty/blank keys and payloads `>= 1 MB`.
- Q: In Slice 1, where should a substitute node store a sloppy-quorum fallback write when a primary replica is unreachable? → A: Store fallback writes in a separate local hint store/namespace (tagged with the intended primary node) and check both primary and hint stores on local reads, leaving background hint delivery for Slice 2.
- Q: What observability/SLI instrumentation should be built into Slice 1 given the constitution's SLI verification gate? → A: Emit in-process OpenTelemetry metrics for request latencies, local storage latencies, durable/buffered write tracking, quorum timeouts, and divergent version counts (verifiable in automated tests), while deferring Prometheus scraping, Grafana dashboards, and the Control UI to Slice 3.
- Q: What should happen when a client sends `put(key, emptyContext, object)` for a key that already has stored versions? → A: Treat it as a fresh causal root using a strictly monotonic per-node counter (greater than any prior counter used by that coordinator for the key) so the new write is never discarded as an older ancestor, creating a concurrent sibling if other coordinators wrote earlier.

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Single-Key Read and Write Operations (Priority: P1)

A client application stores and retrieves opaque data objects under 1 MB by string key via `put(key, context, object)` and `get(key)` requests sent to any node in the cluster, receiving versioned objects and an opaque causal context so subsequent writes build on prior reads.

**Why this priority**: Storing and retrieving single-key objects with causal context is the foundational capability of the key-value store; without it, no replication, reconciliation, or durability behaviors have value.

**Independent Test**: Can be fully tested against a single-node or 3-node cluster with `(N=3, R=2, W=2)` by issuing `put` and `get` requests for keys under 1 MB and verifying stored bytes, context round-tripping, and zero-hop forwarding when hitting a non-replica node.

**Acceptance Scenarios**:

1. **Given** an empty cluster and a key `"cart-123"`, **When** a client submits `put("cart-123", emptyContext, payload)` where `payload` is under 1 MB, **Then** the cluster persists the object and returns a write acknowledgment with updated causal context.
2. **Given** `"cart-123"` was previously written, **When** a client submits `get("cart-123")` to any node (including a node outside the key's top `N` preference list), **Then** the node routes/coordinates the read and returns the stored byte payload along with an opaque causal context.
3. **Given** a client submits `put("big-key", context, payload)` where `payload` is 1 MB or larger, **When** the request is validated, **Then** the node rejects the write with a client error before replicating or buffering it.

---

### User Story 2 - Consistent Ring Routing & Sloppy Quorum Replication (Priority: P2)

A cluster operator configures replication factor `N`, read quorum `R`, and write quorum `W` (defaulting to `N=3, R=2, W=2` so `R + W > N`), and the cluster distributes keys across `Q` equal-sized fixed partitions of the 128-bit MD5 ring so every request completes even if fewer than `N` primary nodes are reachable.

**Why this priority**: Consistent partition placement and sloppy quorum replication are what allow the system to scale horizontally across distinct physical hosts while remaining available under node failures.

**Independent Test**: Can be tested independently on a multi-node cluster (`>= 4` physical nodes) by verifying preference lists contain `N` distinct physical nodes, shutting down 1 of the top `N` nodes, and verifying `put` (`W=2`) and `get` (`R=2`) still succeed using the next healthy physical node in the ring.

**Acceptance Scenarios**:

1. **Given** a cluster of `S` physical nodes sharing `Q` equal-sized fixed partitions (`Q/S` tokens per node), **When** a key's 128-bit MD5 hash is mapped to the ring, **Then** its preference list selects the first `N` healthy distinct physical nodes walking clockwise, skipping duplicate virtual tokens belonging to the same physical host.
2. **Given** `(N=3, R=2, W=2)` and one of the top 3 preference-list nodes is unreachable, **When** a client issues a `put`, **Then** the coordinator skips the unreachable node, replicates to the next healthy node in the preference list, and returns success once `W` replicas acknowledge.
3. **Given** fewer than `W` healthy replicas acknowledge a `put` (or fewer than `R` respond to a `get`) before the request timeout, **When** the coordinator state machine times out, **Then** the operation fails explicitly with an unavailable/quorum-not-met error rather than hanging or returning unverified success.
4. **Given** a client reads from `R` replicas where one replica holds a stale causal ancestor, **When** the read coordinator receives the late or differing responses, **Then** it returns the reconciled result immediately and asynchronously repairs the stale replica.

---

### User Story 3 - Causal Versioning, Conflict Reconciliation & Truncation (Priority: P3)

When concurrent writes occur during network partitions or missed reads, the cluster tracks causal history using vector clocks, automatically collapses causal ancestors on the server, returns concurrent leaf branches to the client for semantic merging (or resolves via optional Last-Write-Wins mode), and caps vector clock growth at 10 entries.

**Why this priority**: Eventual consistency with high write availability requires safe divergence detection and bounded metadata size so concurrent updates never silently overwrite each other or cause unbounded header growth.

**Independent Test**: Can be tested independently by issuing two concurrent `put` operations with the same prior context to different coordinators, verifying `get` returns both sibling versions plus a combined context, writing back a merged value to collapse the conflict, and verifying clock truncation after 10 distinct writers.

**Acceptance Scenarios**:

1. **Given** version `A` with vector clock `[(n1, 1)]` and version `B` with vector clock `[(n1, 1), (n2, 1)]`, **When** a read collects both `A` and `B`, **Then** syntactic reconciliation automatically discards `A` and returns only `B`.
2. **Given** two concurrent writes from the same prior context producing `[(n1, 2)]` and `[(n2, 2)]` in standard semantic mode, **When** a client issues `get(key)`, **Then** the response includes both concurrent leaf objects and a combined context, and a subsequent `put(key, combinedContext, mergedObject)` collapses the branches into a single descendant version.
3. **Given** a cluster instance configured with optional Last-Write-Wins (LWW) mode, **When** concurrent branches exist on `get(key)`, **Then** the coordinator resolves conflicts automatically using timestamps and returns a single winning version.
4. **Given** an object's vector clock reaches 10 `(node, counter, timestamp)` entries and an 11th distinct coordinator writes to it, **When** the coordinator updates the vector clock, **Then** the oldest entry by timestamp is evicted so the clock size remains capped at 10.

---

### User Story 4 - Partition-Isolated Storage, Write Buffering & Durable Quorum Writes (Priority: P4)

Each node persists primary objects in partition-isolated local storage units, absorbs writes via an in-memory buffer checked on reads and flushed periodically, and executes a synchronous durable write on 1 of the `N` replicas per `put` so durability risk is bounded without breaching tail-latency targets.

**Why this priority**: Partition isolation enables fast bulk transfer in later lifecycle features, while write buffering paired with 1-of-`N` synchronous durability is essential to keep `p99.9` write latency low without silent total-loss risk.

**Independent Test**: Can be tested independently by inspecting per-partition storage directories/units on disk, verifying reads hit buffered un-flushed writes immediately, and verifying at least 1 replica persists a `put` synchronously before the write returns.

**Acceptance Scenarios**:

1. **Given** a node hosting multiple partitions `P1` and `P2`, **When** keys belonging to `P1` and `P2` are written, **Then** each partition's data is stored in its own isolated logical unit so `P1` can be read, archived, or iterated without scanning `P2`.
2. **Given** a write is accepted into a node's in-memory write buffer prior to background flush, **When** a local read for that key arrives before the flush runs, **Then** the read checks the in-memory buffer first and returns the buffered version.
3. **Given** a `put` request coordinated for `N` replicas, **When** the coordinator dispatches replica writes, **Then** it designates 1 of the `N` replicas to perform a synchronous durable disk write and defaults to returning success as soon as any `W` replicas acknowledge (with an instance configuration option to require the designated durable replica's acknowledgment within `W`, falling back to designate another healthy replica if the primary durable target fails).

---

### Edge Cases

- What happens when `get(key)` finds no stored version on any of the `R` responding replicas? The coordinator returns a distinct Not Found result (`404`) rather than returning an empty value or quorum error.
- What happens when a client sends an empty/missing key or a `0`-byte payload on `put`? Empty or blank keys are rejected with a client error; `0`-byte payloads (`0 <= bytes < 1,048,576`) are valid and persisted normally.
- What happens when `R + W <= N` is configured on an instance? The system allows configurable `(N, R, W)` per instance, warns if `R + W <= N` (weak quorum), and rejects invalid configurations where `R <= 0`, `W <= 0`, `N <= 0`, `R > N`, or `W > N`.
- What happens when fewer than `N` healthy distinct physical nodes exist in the entire cluster? The preference list includes all available distinct physical nodes (`< N`), and operations succeed if at least `W` (for writes) or `R` (for reads) respond; otherwise they fail with quorum-not-met.
- What happens when a client sends an empty, missing, or malformed causal context on `put`? Empty/missing context is treated as a new causal root (no prior context ancestors) where the coordinator assigns a strictly monotonic per-node counter greater than any prior counter it used for that key (preventing accidental ancestor-discarding and producing a concurrent sibling if other coordinators wrote earlier); malformed/corrupted context is rejected with a client error.
- What happens when the same node receives a write for a key it does not own? It performs zero-hop forwarding to a node in the key's top `N` preference list rather than acting as a blind non-replica coordinator.
- What happens when vector clock truncation evicts an older `(node, counter)` entry and a stale replica later surfaces? The system preserves bounded 10-entry metadata, accepts the potential false-concurrency surface for client/LWW reconciliation, and does not crash or corrupt storage.
- What happens when the coordinator prefers the fastest responder from the preceding read (encoded in context) as the next write coordinator, but that node is unreachable? It falls back cleanly to the next healthy node in the key's top `N` preference list.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: System MUST expose single-key `get(key)` and `put(key, context, object)` operations over HTTP for non-empty string keys and opaque byte-array values from `0` bytes up to strictly under `1 MB` (`1,048,576` bytes), returning a Not Found result when `get` finds no stored versions across `R` quorum responses and rejecting empty/blank keys or payloads `>= 1 MB` with a client error.
- **FR-002**: System MUST hash string keys using 128-bit MD5 to map keys onto a circular `[0, 2^128)` identifier ring.
- **FR-003**: System MUST partition the 128-bit ring into `Q` equal-sized fixed partitions (`Strategy 3`) and assign `Q/S` tokens evenly across `S` physical nodes, walking clockwise and skipping duplicate physical hosts to build each key's preference list of distinct physical nodes.
- **FR-004**: System MUST support configurable `(N, R, W)` quorum parameters per instance, defaulting to `(3, 2, 2)`, and reject invalid quorum configurations (`N < 1`, `R < 1`, `W < 1`, `R > N`, or `W > N`).
- **FR-005**: Any node receiving a `get` or `put` request MUST check its local membership table and forward the request via zero-hop routing to a node in the key's top `N` preference list if the receiving node is not in the top `N`.
- **FR-006**: Write coordination MUST prefer the fastest responding replica recorded in the incoming read `context` when available and in the top `N`, falling back to any healthy top-`N` node otherwise.
- **FR-007**: Each request on a coordinator MUST execute a bounded per-request state machine that identifies the preference list, dispatches requests to up to `N` healthy distinct physical nodes, waits up to a configurable timeout for `W` write acks or `R` read responses, and returns an explicit error if quorum is not met.
- **FR-008**: On `get`, the coordinator MUST run server-side syntactic reconciliation to discard causal ancestors, return all remaining concurrent leaf versions alongside a combined opaque `context` (or a single winning version if LWW mode is configured), and asynchronously perform read repair on stale replicas after replying to the client.
- **FR-009**: On `put`, the coordinator MUST set its `(nodeId, counter, timestamp)` entry in the vector clock derived from `context` to a strictly monotonic counter greater than both the incoming context's counter for `nodeId` and any prior counter previously assigned by that coordinator for the key (preventing empty-context writes from being treated as older ancestors), evict the oldest entry when the clock exceeds the configured cap (default `10` entries), and replicate the new version to `N` reachable preference-list nodes.
- **FR-010**: Each node MUST isolate primary key-value data per partition behind a pluggable storage interface so individual partitions can be stored, scanned, and transferred independently, and MUST maintain a separate local hint store/namespace (checked alongside primary partitions on local reads) for sloppy-quorum fallback writes tagged with their intended primary node.
- **FR-011**: Each node MUST maintain an in-memory write buffer checked first on reads and flushed asynchronously to persistent storage, while the write coordinator MUST designate `1` of the `N` replicas per `put` to execute a synchronous durable write to disk. Whether `put` waits for that durable replica within the `W` acknowledgments MUST be configurable per instance, defaulting to returning once any `W` replicas acknowledge (or, when strict durable-ack mode is enabled, requiring the durable replica's acknowledgment within `W` with fallback designation if it fails).
- **FR-012**: Request handling MUST decouple network I/O and routing from storage and coordination worker execution using a staged event-driven pipeline.
- **FR-013**: All nodes MUST operate in a trusted internal environment without client authentication/authorization overhead or cross-key ACID transaction guarantees.
- **FR-014**: Each node MUST emit in-process OpenTelemetry SLI metrics for `get`/`put` request latencies, per-hop routing and coordination latencies, local storage read/write latencies, durable vs. buffered write counts, quorum timeout counts, and divergent version counts (verifiable via automated tests in Slice 1).

### Key Entities

- **VersionedObject**: Represents a single stored value version for a key, containing the opaque byte payload (`< 1 MB`), its associated `VectorClock`, and creation/update metadata.
- **VectorClock**: A bounded list (default max `10` entries) of `(nodeId, counter, lastUpdatedTimestamp)` tuples representing causal lineage and supporting ancestor comparison (`<=`) and oldest-entry eviction.
- **CausalContext**: Opaque serialized metadata returned by `get` and supplied on `put`, encoding the merged vector clock(s) and fastest-responding replica hint for write-coordinator selection.
- **RingPartition**: One of `Q` equal-sized fixed slices of the 128-bit MD5 keyspace, mapped to a primary owner and an ordered clockwise preference list of `N` distinct physical nodes.
- **QuorumConfig**: Per-instance tuple `(N, R, W)` governing replication width and read/write quorum thresholds, conflict resolution mode (`SEMANTIC` default or `LWW`), and durable-ack policy (`ANY_W` default or `REQUIRE_DURABLE_IN_W`).

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: End-to-end client `get` and `put` operations complete in under `300ms` at the `99.9th percentile` (`p99.9`) under steady-state cluster load, with coordinator request handling under `200ms` at `p99.9` and per-hop routing overhead under `50ms` at `p99.9`.
- **SC-002**: Quorum replication round-trips (`W` writes or `R` reads) complete in under `100ms` at `p99.9`, with at least `99.9%` of requests completing without quorum timeout under normal and single-node-down conditions.
- **SC-003**: Local storage reads/writes complete in under `50ms` at `p99.9` (and buffered writes in under `15ms` at `p99.9`), with zero silent data drops on designated synchronous durable writes.
- **SC-004**: Ring/preference-list lookups complete in under `5ms` at `p99.9`, and syntactic vector-clock reconciliation completes in under `30ms` at `p99.9`.
- **SC-005**: Key distribution across `S` nodes using `Q` equal-sized partitions keeps per-node key/request distribution within `15%` of the cluster mean under uniform key hashes.
- **SC-006**: Concurrent writes from independent coordinators are detected and surfaced as sibling versions in `100%` of cases (below the 10-entry truncation cap) and collapse cleanly to a single version upon client merge `put`.

## Assumptions

- Cluster membership in Slice 1 can be bootstrapped from a static cluster configuration (`S` nodes, `Q` partitions, seed/peer addresses); dynamic 1-second gossip, admin `join`/`remove` transfers, background hinted handoff probing/delivery, Merkle anti-entropy, and Prometheus scraping / Grafana dashboards / Control UI are delivered in Slices 2 and 3 (while in-process OpenTelemetry SLI metric hooks are included in Slice 1).
- `Q` is chosen to be much larger than `S` (e.g., `Q = 256` or `1024`) and divisible or evenly balanced across initial nodes so Strategy 3 token allocation stays within the 15% balance target.
- A simulated or real multi-node deployment on localhost/internal network is used to validate `p99.9` latency budgets and single-node failure behavior.
- Request timeouts and read-repair grace windows are configurable with defaults tuned inside the `200ms` coordinator `p99.9` budget.
