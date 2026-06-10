# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

A Spring Boot starter providing broker-less messaging on ZeroMQ (JeroMQ) with CURVE encryption, annotation-driven APIs, a vector-first data model, and distributed CPU/GPU compute. Maven multi-module project, group `com.example`, version `0.1.0-SNAPSHOT`.

## Build Requirements & Commands

**JDK 25 is required.** The parent POM hardcodes `<release>25</release>` with `--enable-preview` and `--add-modules=jdk.incubator.vector` (the Vector API is used by `zeromq-compute` CPU engines). Builds on older JDKs fail with `release version 25 not supported`. Surefire passes the same flags to tests.

There is **no Maven wrapper** in the repo — use `mvn` directly (older docs/rules referencing `./mvnw` are outdated).

```bash
mvn clean install                  # build all modules
mvn -pl zeromq-core test           # test a single module
mvn -pl zeromq-core test -Dtest=VectorTest          # single test class
mvn -pl zeromq-core test -Dtest=VectorTest#method   # single test method
mvn spotless:apply                 # format (required before commit)
mvn spotless:check                 # verify formatting
mvn -pl zeromq-docs prepare-package  # build AsciiDoc docs -> zeromq-docs/target/generated-docs
```

Profiles: `-Dgpu` activates the GPU profile; `-Dbenchmarks` adds JMH dependencies.

**sample-app is not in the parent `<modules>` list.** It uses the parent POM but must be built/run from its own directory, and depends on the SNAPSHOT starter, so install the reactor first:

```bash
mvn clean install -DskipTests      # from repo root
cd sample-app && mvn spring-boot:run
```

Formatting is Google Java Format (GOOGLE style) enforced by Spotless, which is bound into the default build of every module.

## Module Architecture

Dependency flow: `zeromq-core` → `zeromq-autoconfigure` → `zeromq-annotations` / `zeromq-compute` → `zeromq-spring-boot-starter` (thin aggregator jar) → `zeromq-examples` / `sample-app`.

- **zeromq-core** — foundation with no Spring Boot auto-config of its own (components registered via legacy `META-INF/spring.factories`): `ZmqContextHolder` (singleton ZContext), `ZmqSocketFactory` (creates sockets with security applied), `MessageConverter` SPI (`JacksonMessageConverter`, `VectorMessageConverter`), `ZmqSecurityConfig` (NONE/PLAIN/CURVE), `ZAuthKeyGenerator` + `ZmqZapAuthenticator` (CURVE/ZAP), the vector data model (`Vector` interface; `DenseVector`, `SparseVector`, `NamedVector`, `BatchVector`), and custom exceptions (`ZeroMQException`, `SerializationException`, `SecurityException`).

- **zeromq-autoconfigure** — `ZeroMqAutoConfiguration` (registered in `META-INF/spring/...AutoConfiguration.imports`) and **`ZeroMqTemplate`**, the central high-level API: `publish`/`subscribe` (PUB/SUB), `request`/`reply` (REQ/REP), `push`/`pull` (PUSH/PULL), each with overloads taking a `ZmqSecurityConfig.CurveConfig`. `ZeroMqProperties` binds to prefix **`spring.zeromq`**. Well-known socket addresses live under `spring.zeromq.named.*` (defaults in this module's `application.yml`); examples and compute workers resolve endpoints from there rather than hardcoding them.

- **zeromq-annotations** — declarative layer: `@EnableZeroMQ` imports `ZeroMQAnnotationConfiguration`; `@ZeroMQPublisher` is applied via an AOP aspect (`ZeroMQPublisherAspect`), `@ZeroMQSubscriber` via `ZeroMQSubscriberProcessor`/`ZeroMQAnnotationPostProcessor`; pluggable registries for converters and error handlers plus a listener-container factory. **Parts of this module are still stubbed** — see TODO.md before relying on or extending it.

- **zeromq-compute** — `ComputeEngine`/`ComputeTask`/`ComputeResult` abstraction with CPU (SIMD via `jdk.incubator.vector`), GPU (CUDA/OpenCL/TensorRT), and ML (TensorFlow/ONNX/PyTorch) engines; scientific kernels (FFT, linear algebra, statistics); `DistributedComputeService` pushes tasks to workers over named PUSH/PULL endpoints and collects `ComputeResult`s over PUB/SUB.

- **zeromq-examples** — runnable Spring components for each messaging pattern (pub/sub, req/rep, push/pull, security, vectors, GPU/ML/scientific compute, microservices demo). They run inside **sample-app**, gated by `sampleapp.*.enabled` feature toggles in `sample-app/src/main/resources/application.yml` (all default `false`).

## Key Conventions

These come from `.cursor/rules/` (project, code, and business rules) and apply repo-wide:

- **Broker-less only**: messaging relies solely on JeroMQ. Do not add RabbitMQ, Kafka, or any external broker.
- **Security first**: CURVE encryption for production; PLAIN/NONE allowed only for dev profiles. Generate keys via `ZAuthKeyGenerator`. Never log private keys or passphrases; security-sensitive actions (key generation, CURVE handshake) are logged at INFO with a correlation ID.
- **Vector-first data model**: services exchange `Vector` types where possible; vector types are immutable (final fields, no setters).
- **Package structure**: base package `com.example.zeromq` with sub-packages `core`, `autoconfig`, `annotation`, `compute`. Custom exceptions end in `Exception`; configuration classes end in `Config`.
- **Error handling**: throw the custom exceptions; do not swallow checked exceptions or leave `return null` stubs (TODO.md mandates explicit `UnsupportedOperationException` for anything not implementable).
- **Resource management**: close ZMQ sockets/contexts in `@PreDestroy` or try-with-resources; graceful shutdown must close sockets and the ZContext.
- **Observability**: socket operations emit Micrometer metrics (`messagesSent`, `messagesReceived`, `latencyMs`). Logging via SLF4J `LoggerFactory` with placeholders — INFO for lifecycle events, DEBUG for payloads.
- **Back-pressure**: respect ZMQ high-water-mark settings from configuration.
- **Versioned topics**: topic names carry a version prefix (e.g., `v1.orders`).
- **Dependency management**: all third-party versions are declared in the parent `pom.xml`; no version overrides in module POMs.
- **Testing**: JUnit 5 (`@Test`, `@Nested`), Mockito; test classes named `<ClassName>Test` under `src/test/java` mirroring the main package. Note: **no test directories currently exist in the repo** — tests called for in TODO.md still need to be created.

## Current State / Gotchas

- `TODO.md` is the authoritative tracker of incomplete work: stubbed methods (especially in `zeromq-annotations`), missing tests, and acceptance criteria per batch. Consult it before modifying those areas.
- The 100KB `README.md` is a copy-paste-style specification document; the actual code has drifted from it in places (e.g., the properties prefix is `spring.zeromq`, not `zeromq` as older rules state). Trust the code over the README when they disagree.
- There is no `.github/` directory — CI workflows referenced in the rules (`ci.yml`) do not exist yet.
