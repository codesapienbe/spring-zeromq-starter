# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

A Spring Boot starter for broker-less, high-throughput messaging on ZeroMQ (JeroMQ) with CURVE
encryption. The library has one driving goal: sustained ~1M messages/second throughput with
bounded back-pressure, enforced by an in-repo benchmark gate. Maven multi-module project, group
`com.example`, version `0.1.0-SNAPSHOT`.

## Build & Test Commands

**JDK 21+ required.** There is no Maven wrapper — use `mvn` directly.

```bash
mvn clean install                       # build + all tests (includes the 1M-message benchmark)
mvn -pl zeromq-core test                # one module
mvn -pl zeromq-autoconfigure test -Dtest=ZeroMqTemplateIntegrationTest          # one class
mvn -pl zeromq-autoconfigure test -Dtest=ThroughputBenchmarkTest \
    -Dzeromq.benchmark.minRate=1000000  # enforce the 1M msg/s gate (default floor: 100k)
mvn spotless:apply                      # format (Google Java Format; check runs at verify)
```

Benchmark tunables: `zeromq.benchmark.messages` (default 1,000,000), `zeromq.benchmark.producers`,
`zeromq.benchmark.payloadBytes`, `zeromq.benchmark.minRate`. `ContainerizedLoadTest` needs a
Docker daemon (Testcontainers builds a python+pyzmq image); it is skipped automatically without
one. Reference numbers: ~1.28–1.49M msg/s on a 4 vCPU Linux container.

## Architecture

Three modules: `zeromq-core` → `zeromq-autoconfigure` → `zeromq-spring-boot-starter` (thin
aggregator). Everything else (annotations, compute, vectors, examples, sample-app, docs) was
deliberately removed in the high-throughput restructure — do not reintroduce without need.

- **zeromq-core** — plain library, no auto-config registration of its own: `ZmqContextHolder`
  (singleton ZContext, configurable I/O threads), `ZmqSocketFactory` (security-configured
  sockets), `ZmqSecurityConfig` (NONE/PLAIN/CURVE) + `ZAuthKeyGenerator` + `ZmqZapAuthenticator`,
  `MessageConverter` SPI with `ByteArrayMessageConverter` (priority 100, zero-copy hot path) and
  `JacksonMessageConverter` (POJOs→JSON), exceptions (`ZeroMQException`, `SerializationException`,
  `SecurityException`).

- **zeromq-autoconfigure** — `ZeroMqAutoConfiguration` (registered in
  `META-INF/spring/...AutoConfiguration.imports`; defines all beans, including the core ones),
  `ZeroMqProperties` (prefix `spring.zeromq`), **`ZeroMqTemplate`** (the public API), and the
  engine in `com.example.zeromq.autoconfig.engine`:
  - `SendChannel` — long-lived PUSH (connect) / PUB (bind) socket, monitor-guarded sends.
  - `ReceiveLoop` — one daemon thread per SUB/PULL consumer; socket created, used and closed on
    that thread only.
  - `RequestChannel` — one DEALER per endpoint; event-loop thread owns the socket; callers
    enqueue and get `CompletableFuture`s; 8-byte correlation-id frames; timeout sweeping.
  - `ReplyServer` — ROUTER event loop + worker executor (virtual threads when
    `reply.worker-threads <= 0`). Wire protocol: `[identity][correlationId][payload]`.

**Invariants the engine relies on — preserve these when editing:**
1. Never create a socket per operation; channels are cached per endpoint (+ CURVE key identity).
2. A ZMQ socket is owned by exactly one thread, or every access is behind one monitor.
3. Event-loop sockets use ~1ms receive timeouts; receive loops use `receive-poll-interval`.
4. Back-pressure: HWM + send timeout → failed send throws `ZeroMQException`; never buffer
   unboundedly in the JVM. PUB drops at HWM by ZeroMQ design.
5. The `byte[]` converter must stay highest-priority; benchmarks depend on the zero-copy path.

## Key Conventions

- **Broker-less only**: JeroMQ; never add RabbitMQ/Kafka/etc.
- **Security**: prod profile requires CURVE — `ZeroMqAutoConfiguration` fails startup otherwise.
  Keys via `ZAuthKeyGenerator`; never log secret keys.
- **Formatting**: Google Java Format via Spotless, bound to the build.
- Base package `com.example.zeromq`; exceptions end in `Exception`; SLF4J with
  `component=... event=...` structured messages, INFO lifecycle / DEBUG payloads.
- Versions only in the parent POM. Topics carry a version prefix (`v1.orders`).
- Tests: JUnit 5 + AssertJ + Awaitility, `<ClassName>Test` mirroring packages. Integration
  tests bind real TCP sockets on free loopback ports (`freeEndpoint()` pattern).

## Gotchas

- The benchmark runs in the default build with a conservative 100k msg/s floor so CI doesn't
  flake; the 1M gate is opt-in via `-Dzeromq.benchmark.minRate`.
- PUB/SUB has the slow-joiner property: tests publish in an Awaitility retry loop until the
  subscriber receives. Don't "fix" that by sleeping.
- `ZAuthKeyGenerator.computePublicKey` intentionally throws (JeroMQ limitation) — pinned by test.
- No `.github/` CI yet; see TODO.md for the remaining work list.
