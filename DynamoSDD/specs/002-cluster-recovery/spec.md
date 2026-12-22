# Feature Specification: Cluster Lifecycle and Recovery

**Feature**: 002-cluster-recovery | **Created**: 2026-12-22 | **Status**: Draft
**Input**: Complete source components 4/5 and background admission control after 001.

## User Scenarios & Testing

### User Story 1 - Recover Divergence (Priority: P1)

Operators keep writing during failures and recover replicas even after hints are lost.
**Why this priority**: Sloppy writes need convergence.
**Independent Test**: Stop primary, write via substitute, restart and verify automatic delivery; independently damage replica and verify repair without GET.
**Acceptance Scenarios**:
1. Failed-primary hint survives restart and deletes only after confirmed durable delivery.
2. Unequal partition roots trigger differing-branch traversal and bidirectional divergent-key repair.
3. An old delivery acknowledgment cannot erase a newer hint.

### User Story 2 - Explicit Membership and Transfer (Priority: P2)

Operators explicitly join/remove nodes; seeds and one-second gossip converge persisted history and balanced routing.
**Why this priority**: Reconfiguration must preserve access.
**Independent Test**: Join fourth node through seed, transfer existing keys, remove a node and restart; verify history and bytes.
**Acceptance Scenarios**:
1. Admin acknowledgment follows durable timestamped event persistence.
2. A joining node discovers existing history through seeds before admission.
3. Target confirms offer before durable import; failures retain source, replay is safe.
4. RPC failure updates local liveness without global removal.

### User Story 3 - Protect Foreground (Priority: P3)

Maintenance yields when trailing storage p99 rises.
**Why this priority**: Recovery must respect foreground budgets.
**Independent Test**: Controlled timestamps drive high/expired samples and throttle/resume.
**Acceptance Scenarios**:
1. Trailing-60-second foreground p99 above budget reduces maintenance and raises throttle metric.
2. Background errors remain visible and retries continue on subsequent ticks.

### Edge Cases

Deterministic timestamp/origin/event-ID ordering handles concurrent admin history. Reject final-node removal. Liveness is local only. IDs survive restart. Retain donor copies through eventual reconfiguration. Failed seeds do not cause isolated admission. Full-history gossip has measured byte overhead.

## Requirements

- **FR-001**: Persist explicit JOIN/REMOVE history; random-peer gossip every 1 second; seed-first admission.
- **FR-002**: Balanced floor/ceil Q/S fixed ownership and identical distinct-host preferences.
- **FR-003**: Local failure attempt <100ms, retry recovered peers, no global failed state.
- **FR-004**: Durable hints and revision-checked deletion, queue/deviation/lag metrics.
- **FR-005**: Partition Merkle roots/branches and bidirectional differing-key repair, including lost hints.
- **FR-006**: Idempotent offer/confirm before durable transfer, source retention on failure.
- **FR-007**: Maintenance admission from trailing-60s foreground storage p99, excluding background I/O.
- **FR-008**: Expose history/local liveness/transfer/convergence and instrument errors/durations/gossip/throttles.
- **FR-009**: Unit/network/fault/restart/lifecycle tests cover stories and tradeoffs.

### Key Entities

MembershipEvent, ClusterState, PeerFailure, Hint, partition MerkleTree, TransferOffer, BackgroundAdmission.

## Success Criteria

- **SC-001**: Four-node single-failure writes succeed; restored replicas converge without client repair.
- **SC-002**: Reachable histories/routing converge within five local gossip intervals including restart.
- **SC-003**: Every placement has floor/ceil Q/S primaries and distinct replicas; uniform fixture within 15% skew.
- **SC-004**: Interrupted transfers retain last source and replay harmlessly.
- **SC-005**: Foreground excursions reduce admission; sample expiry permits recovery.

## Assumptions

Trusted internal eventual consistency, explicit admin, shared Q/quorum, surviving data and eventual connectivity. Membership is not consensus. Source design is completed across all three features.

