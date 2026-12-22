# Tasks: Cluster Lifecycle and Recovery

## Phase 1: Setup

- [ ] T001 Review core storage/transport contracts and define maintenance boundaries in specs/002-cluster-recovery/contracts/cluster.md (FR-001..009).

## Phase 2: Foundation

- [ ] T002 [P] Write membership replay/Merkle canonical-content tests in src/test/java/io/dynamo/MembershipTest.java before implementation (FR-001/002/005/009; SC-002/003).

## Phase 3: US1 Recovery

Independent test: failed primary receives durable hints after restart; lost hints recover from surviving replicas without GET.

- [ ] T003 [US1] Write real HTTP hint/lost-hint/recovery tests in src/test/java/io/dynamo/RecoveryTest.java (FR-003/004/005/009; SC-001).
- [ ] T004 [US1] Implement MerkleTree.java in src/main/java/io/dynamo, citing data-model.md MerkleTree.depth and MerkleTree.hashes (FR-005).
- [ ] T005 [US1] Implement hint/differential bidirectional repair and local retry in src/main/java/io/dynamo/BackgroundService.java and PeerClient.java, citing data-model.md PeerFailure.until and 001 data-model.md Store.Hint.target, Store.Hint.partition, Store.Hint.versions (FR-003/004/005).
- [ ] T006 [US1] Expose Merkle/bucket RPCs and recovery instrumentation in src/main/java/io/dynamo/DynamoNode.java (FR-005/008).

## Phase 4: US2 Membership

Independent test: seed join/remove/restart converges histories, keeps balanced distinct-host replicas and transfers old data safely.

- [ ] T007 [US2] Implement persisted seeds/admin/history/gossip in src/main/java/io/dynamo/ClusterService.java, citing data-model.md MembershipEvent.id, MembershipEvent.node, MembershipEvent.action, MembershipEvent.timestamp, MembershipEvent.origin, ClusterState.events, ClusterState.active (FR-001/002/008; SC-002/003).
- [ ] T008 [US2] Implement confirmed idempotent transfer in src/main/java/io/dynamo/BackgroundService.java and DynamoNode.java, citing data-model.md TransferOffer.partition, TransferOffer.token, TransferOffer.confirmed (FR-006; SC-004).
- [ ] T009 [US2] Add join/remove/interrupted/duplicate transfer and history restart tests in src/test/java/io/dynamo/RecoveryTest.java and MembershipTest.java (FR-001/002/006/009; SC-002..004).

## Phase 5: US3 Admission

Independent test: controlled foreground samples throttle work and expiry permits recovery.

- [ ] T010 [P] [US3] Implement/test latency admission in src/main/java/io/dynamo/BackgroundService.java and src/test/java/io/dynamo/MetricsTest.java, citing data-model.md BackgroundAdmission.window and BackgroundAdmission.budget (FR-007/008; SC-005).
- [ ] T011 [US3] Verify bounded scheduler retries/error/gossip/transfer SLIs in src/test/java/io/dynamo/RecoveryTest.java (FR-008/009).

## Phase 6: Verification

- [ ] T012 Run lifecycle/fault tests and document measurements/remaining SLO gates in specs/validation.md (FR-009; SC-001..005).

## Dependencies and Parallelism

001 shared models/store/transport precede integration. T002 tests may parallel core tests. US1 -> US2 integration -> US3 verification; pure Merkle model can parallel transport once model contracts exist. Separate files only; shared BackgroundService edits sequential. Functional recovery MVP is intermediate, not final completion.

