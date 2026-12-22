# Tasks: Core KV and Sloppy Quorum

## Phase 1: Setup

- [X] T001 Create Maven Java21 executable build in pom.xml with pinned dependencies and ignore rules in .gitignore (plan stack).
- [X] T002 Implement shared JSON/config in src/main/java/io/dynamo/Json.java and NodeConfig.java, citing data-model.md NodeAddress.id, NodeAddress.url, NodeConfig.partitions, NodeConfig.n, NodeConfig.r, NodeConfig.w, NodeConfig.requestTimeoutMs, NodeConfig.rpcTimeoutMs, NodeConfig.durableMode, NodeConfig.conflictMode (FR-004/013).

## Phase 2: Foundation

- [X] T003 [P] Write causal/ring tests in src/test/java/io/dynamo/ModelTest.java before implementations (FR-002/003/009; SC-004/005/006).
- [X] T004 Implement VectorClock.java, VersionedValue.java, Versioning.java and Ring.java in src/main/java/io/dynamo, citing data-model.md VectorClock.entries, VectorClock.Entry.counter, VectorClock.Entry.timestamp, VersionedValue.value, VersionedValue.clock, VersionedValue.timestamp, VersionedValue.writer, Ring.partition, Ring.preferenceList (FR-002/003/009).
- [X] T005 [P] Write storage isolation/buffer/durability/counter/race/crash tests in src/test/java/io/dynamo/RocksStoreTest.java and CrashProcess.java before storage implementation (FR-010/011; SC-003).

## Phase 3: US1 Single-Key HTTP

Independent test: real 1/1/1 node reads/writes bytes and context, validates missing/oversize/malformed errors.

- [X] T006 [US1] Write API tests in src/test/java/io/dynamo/ClusterTest.java before endpoint implementation (FR-001/005/006).
- [X] T007 [US1] Implement key/context validation in src/main/java/io/dynamo/CausalContext.java and DynamoNode.java, citing data-model.md KeyValue.key, KeyValue.value, CausalContext.clock, CausalContext.coordinator (FR-001/006).
- [X] T008 [US1] Implement bounded ingress/storage/coordinator staging and HTTP endpoints in src/main/java/io/dynamo/DynamoNode.java and Main.java (FR-001/005/012/013).

## Phase 4: US2 Sloppy Quorum

Independent test: four real HTTP nodes, failed primary substituted, insufficient distinct acknowledgments fail within deadline.

- [X] T009 [US2] Add real forwarding/failure/timeout/quorum tests in src/test/java/io/dynamo/ClusterTest.java (FR-004/005/007; SC-001/002/005).
- [X] T010 [US2] Implement snapshot routing/deadlines/parallel RPC/fallback/local failure in src/main/java/io/dynamo/QuorumCoordinator.java and PeerClient.java (FR-003..007/012).
- [X] T011 [US2] Implement asynchronous late-response read repair in src/main/java/io/dynamo/QuorumCoordinator.java (FR-008).

## Phase 5: US3 Versioning

Independent test: concurrent contexts yield siblings; combined-context merge collapses; truncation false-concurrency bounded.

- [X] T012 [US3] Test sibling merge/root writes/LWW/truncation/restart in src/test/java/io/dynamo/ModelTest.java and ClusterTest.java (FR-008/009; SC-004/006).
- [X] T013 [US3] Integrate monotonic counter allocation/reconciliation/fastest-hint context into src/main/java/io/dynamo/QuorumCoordinator.java (FR-006/008/009).

## Phase 6: US4 Persistence

Independent test: partition/hint isolation, immediate buffered reads, durable abrupt-exit survival and default/strict ack timing.

- [X] T014 [P] [US4] Implement Store.java and RocksStore.java in src/main/java/io/dynamo, citing data-model.md Store.Hint.target, Store.Hint.partition, Store.Hint.versions; per-key full transition locking, isolated CFs, durable counter blocks, snapshot deletion (FR-010/011; SC-003).
- [X] T015 [US4] Test and integrate designated durable replica and strict fallback modes in src/main/java/io/dynamo/QuorumCoordinator.java and src/test/java/io/dynamo/ClusterTest.java (FR-011).
- [X] T016 [US4] Schedule periodic flush and safe shutdown in src/main/java/io/dynamo/DynamoNode.java (FR-010/011).

## Phase 7: Verification

- [X] T017 Integrate emitted component SLIs in src/main/java/io/dynamo/DynamoNode.java, QuorumCoordinator.java and RocksStore.java via feature003 Metrics.java (FR-014; SC-001..004).
- [X] T018 Run mvn verify and measured workload, document actual results and gaps in specs/validation.md (SC-001..006; constitution VI).

## Dependencies and Parallelism

T001/T002 precede T003/T004. Tests precede corresponding code. With public contracts fixed, independent model tests and storage tests can be written together; T014 storage and T007/010 transport may run in parallel after shared models exist. US1 -> US2 -> US3 integration -> US4 integration. Metrics work in 003 uses shared boundaries, then all component wiring is validated. No simultaneous edits to the same file. MVP US1 is intermediate; all tasks/features remain required.


## Phase 8: Convergence

- [X] T019 Record the implemented storage design (all partition column families created at open; per-stripe memory locks never held across fsync; disk-ordering stripes; group-committed flush on a dedicated thread) with its measured rationale in specs/001-core-kv-quorum/plan.md and research.md, replacing the lazy-family/full-transition-lock description, per Constitution I and plan: storage decision (contradicts)
