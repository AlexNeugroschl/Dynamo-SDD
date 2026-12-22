# Implementation Plan: Observability and Control

**Feature**: 003-observability-control | **Date**: 2026-12-22 | **Spec**: [spec.md](spec.md)

## Summary and Technical Context

Per-node OTel SDK 1.69.1 and Prometheus 1.69.1-alpha, explicit seconds buckets at all SLO thresholds, SDK test reader. Vanilla same-origin HTML/CSS/JS avoids frontend toolchain. Executable Maven JAR, native PowerShell cluster/verify/benchmark, optional Compose Prometheus/Grafana.

## Constitution Check

| Principle | Before research | After design | Evidence |
| --- | --- | --- | --- |
| I | PASS | PASS | design/tasks and genuine Spec Kit lifecycle |
| II | PASS | PASS | all siblings and opaque merge context |
| III | PASS | PASS | independent per-node metrics |
| IV | PASS | PASS | measured p99.9, separate moving p99 admission |
| V | PASS | PASS | OTel/Prometheus/Grafana/control |
| VI | PASS | PASS | metric/export/API/crash/fault tests and measured load |

## Structure and Design

Metrics.java, Benchmark.java; resources/web/{index.html,app.js,style.css}; MetricsTest.java; config/*.json; scripts/{verify,cluster,benchmark}.ps1; deploy/Dockerfile/compose.yaml/prometheus.yml/rules.yml/grafana.

Instance-local SDK avoids global collision in multi-node tests; no keys in labels. Duration buckets include .005/.015/.03/.05/.1/.2/.3/3 seconds. SDK cumulative histograms do not replace bounded trailing-60s foreground sample window. Exact crash loss is external.

Scrape/evaluate 1s, Grafana matching minimum refresh and provisioned datasource/dashboard. Quantile(.999), mean and fraction nodes >15% from mean. UI textContent, UTF-8/base64, reset context on key change, pending/result/error/finally controls.

Benchmark warms up, measures real HTTP attempts, reports samples/errors/environment and threshold status. Missing live monitoring measurements stay unverified. verify checks artifacts/tests; installed Spec Kit workflow can dispatch codex exec/checkpoint, while active session skills avoid repeated context/auth overhead. Resume workflow must not recreate feature.

## Devil's Advocate and Complexity

Histogram estimates differ from exact percentiles. Docker configuration alone does not prove live visibility. No constitution deviations; environment gaps explicitly reported.

