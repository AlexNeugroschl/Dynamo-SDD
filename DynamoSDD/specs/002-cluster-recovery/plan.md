# Implementation Plan: Cluster Lifecycle and Recovery

**Feature**: 002-cluster-recovery | **Date**: 2026-12-22 | **Spec**: [spec.md](spec.md)

## Summary and Technical Context

Extend 001 Java 21/HTTP/RocksDB/OTel with durable history, deterministic ring, seeds, 1s gossip, hints, differential Merkle repair and confirmed transfer. Dedicated maintenance scheduler/workers, bounded RPCs; source component SLOs unchanged.

## Constitution Check

| Principle | Before research | After design | Evidence |
| --- | --- | --- | --- |
| I | PASS | PASS | feature design/tasks before source |
| II | PASS | PASS | repair unions causal leaves |
| III | PASS | PASS | seeds/history/local failure/hints/Merkle/confirmed transfers |
| IV | PASS | PASS | bounded RPC/trailing-60s admission |
| V | PASS | PASS | recovery/gossip/transfer/throttle metrics |
| VI | PASS | PASS | restart/lost hints/replay/failure/admission tests |

## Project Structure and Design

ClusterService.java owns history/seeds; BackgroundService.java owns handoff/repair/transfer; MerkleTree.java hashes canonical partition snapshots; shared Ring.java and DynamoNode.java expose placement/RPC. RecoveryTest.java and MembershipTest.java cover behavior.

Sync persisted serialized events precede ring publication. Deterministic timestamp/origin/ID ordering and logical advancement survive rollback. Seeded joining nodes wait for discovery; initial configured members bootstrap only the deliberately configured first ring. Failure cooldown never becomes removal.

Fixed-depth binary Merkle key buckets hash sorted complete versions including clocks and payloads using SHA-256 solely for content comparison. Equal roots skip; differing branches descend; fetch divergent leaf buckets, compare key digests, merge only differing keys both directions. Repeat through concurrent writes.

Receiver confirms source/target/partition/revision token before durable bounded merge batches. Donor retains old copies even after ack to protect eventual view changes. Newly responsible nodes can repair from retained copies. Reject last-node removal.

Foreground-only 60s storage p99 gates bounded work slices; admission queues retries without blocking clients. Hint delivery runs in a bounded 60 ms time slice per 200 ms tick, re-checking admission before every hint (one hint per tick took over a minute to drain a 1,000-hint backlog; the slice drains it in about 3 s with foreground p99.9 near 7 ms). Maintenance writes carry a separate background_write storage label. Errors are counted without terminating scheduler. Full-history bandwidth measured.

## Devil's Advocate and Complexity

Membership remains eventual, not consensus; surviving copies/connectivity are prerequisites. Retained copies cost space but preserve recovery. Truncated clocks may create siblings; full history scales with cluster size. No constitution deviations.

