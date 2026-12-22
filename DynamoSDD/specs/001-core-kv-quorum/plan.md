# Implementation Plan: Core KV and Sloppy Quorum

**Feature**: 001-core-kv-quorum | **Date**: 2026-12-22 | **Spec**: [spec.md](spec.md)

## Summary and Technical Context

Java 21 bytecode, installed JDK 25/Maven, JDK HttpServer/HttpClient, RocksDB JNI 9.10.0, Jackson 2.18.3, OTel SDK 1.69.1/Prometheus exporter 1.69.1-alpha, JUnit Jupiter 5.12.2. Windows/Linux, trusted internal network, real four-node demonstration. One database/node, lazy partition column families, separate hints/metadata, Java RAM buffer, sync WAL durable writes. Unit, real loopback HTTP, subprocess crash/fault and separately measured workload tests. Source component SLOs and SC-001..006 apply; unit timing is not p99.9 evidence.

## Constitution Check

| Principle | Before research | After design | Evidence |
| --- | --- | --- | --- |
| I | PASS | PASS | spec/design/contracts/tasks precede source |
| II | PASS | PASS | N/R/W validation, distinct fallback, causal leaves |
| III | PASS | PASS | symmetric nodes, storage SPI, partition CFs/hints; 002 recovery |
| IV | PASS | PASS | separate bounded ingress/coordinator/storage pools, deadlines; 002 admission |
| V | PASS | PASS | core OTel, 003 exporter/dashboards/UI |
| VI | PASS | PASS | unit/HTTP/crash/fault/SLI tests and measured load |

## Project Structure and Design

One Maven module in DynamoSDD: src/main/java/io/dynamo, src/test/java/io/dynamo, src/main/resources/web, config, scripts, deploy. Feature design artifacts and contracts define shared APIs before parallel work.

Bounded ingress delegates client operations to coordination workers; replica storage has a separate pool. Shared async HttpClient reuses connections. Snapshot routing, dispatch primary N, replace failed targets clockwise, count distinct physical IDs, tag substitutes with intended-primary hints. Reads include hints. Defaults: request deadline 180ms, attempt 80ms. Explicit 503 on quorum/overload/storage errors. Bound forwarding recursion and propagate remaining deadline. Honor fastest prior read hint on writes. Respond at quorum, repair asynchronously including late replies and preserving hint namespaces.

Reserve durable node-global counter blocks before issuing versions; this implies per-key monotonicity across restart without fsync per buffered write. Root writes use only local causal entry. Compare counters only, timestamps for truncation/LWW; deduplicate identical versions and preserve concurrent leaves.

Key locks cover read/merge/commit/flush. Durable writes merge pending siblings, sync WAL, remove matching buffer only. Hints delete only delivered snapshots after durable ack. Explicit native cleanup.

## Devil's Advocate and Complexity

ANY_W may return before fsync; strict waits. Truncation creates false concurrency, sloppy quorums may not intersect, weak R+W warns. Single-node tests use 1/1/1. Exact lost RAM counts need external crash comparison. Benchmark records samples/workload/environment. 002/003 complete deferred scope. No constitution violations.
