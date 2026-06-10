# Spring ZeroMQ Starter — TODO

The codebase was restructured around a single goal: a stable, benchmarked, high-throughput
messaging core. The annotation layer, compute engines, vector data model, examples and sample
app were removed; `ZeroMqTemplate` was rewritten on long-lived channels (see README for the
architecture). This list tracks what remains.

## Done in the restructure

- [x] Long-lived channel engine: one socket per endpoint (PUSH/PUB lock-guarded send channels,
      DEALER request channel with correlation ids, ROUTER reply server with worker pool,
      dedicated receive-loop threads for SUB/PULL).
- [x] Back-pressure via configurable high-water-marks + send timeout (fail fast, no unbounded
      buffering).
- [x] Zero-copy `byte[]` converter for hot paths; Jackson for POJOs.
- [x] Lean `spring.zeromq.*` properties; prod profile fails fast without CURVE.
- [x] Test suite: converter/key unit tests, end-to-end TCP integration tests for all three
      patterns (incl. concurrent request correlation), auto-configuration tests.
- [x] Throughput gate: 1,000,000-message PUSH/PULL benchmark in the default build
      (measured ~1.28–1.49M msg/s on a 4 vCPU Linux container; default floor 100k msg/s,
      enforce 1M with `-Dzeromq.benchmark.minRate=1000000`).
- [x] Testcontainers external-load test (containerized pyzmq client → library PULL consumer),
      auto-skipped without Docker.
- [x] Build retargeted to JDK 21 (preview flags and incubator Vector API removed).

## Remaining

- [ ] **Run `ContainerizedLoadTest` on a Docker-enabled machine** and record the measured
      cross-container ingest rate (the sandbox used for the restructure had no Docker daemon).
- [ ] CURVE end-to-end integration test (client/server key pairs over loopback TCP) — security
      code paths are currently covered only indirectly.
- [ ] CI workflow (`.github/workflows/ci.yml`): build + tests + Spotless on PR; nightly
      benchmark job on a fixed-size runner publishing the measured rate.
- [ ] Latency benchmark for request/reply (p50/p99 under load) to complement the throughput
      gate — relevant to end-to-end latency budgets.
- [ ] Optional idempotency helper (message-id header + de-dup hook) per the business rules'
      at-least-once guidance.
- [ ] Reconnect/partition tests: peer restart while producers are pushing (verify back-pressure
      engages and recovery is clean).
- [ ] Decide on a real Maven groupId and publishing pipeline before any external consumption.
