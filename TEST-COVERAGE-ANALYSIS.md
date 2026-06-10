# Test Coverage Analysis

## Executive Summary

The project currently has **zero test files** across all 8 modules, despite having test
infrastructure (JUnit 5, Mockito, AssertJ, Awaitility) fully configured in the Maven
build. This document identifies the highest-value areas for test investment and proposes
concrete test classes with specific scenarios.

**Source files:** 86 Java files across 8 modules
**Test files:** 0
**Current line coverage:** 0%
**Target line coverage:** >= 80% for all non-example modules

---

## Priority 1 -- Critical (Core infrastructure, used by every other module)

### 1.1 `zeromq-core` -- Data structures and serialization

These classes are pure logic with no external dependencies, making them the easiest and
most valuable place to start.

#### `DenseVector` / `SparseVector` / `NamedVector` / `BatchVector`

| Test class | Scenarios |
|---|---|
| `DenseVectorTest` | Construction from float[] and double[]; defensive copy on construction; `zeros()` / `ones()` / `random()` factories; `add`, `subtract`, `multiply`, `hadamard` with matching and mismatched dimensions; `dotProduct` correctness; `normalize` and zero-vector exception; `norm()`; `equals`/`hashCode` contract; `toString` for small and large vectors; immutability (modifying source array does not change vector) |
| `SparseVectorTest` | Construction with valid and invalid indices; NaN and zero filtering; `fromDense` with tolerance; `get` for stored and unstored indices; `set` returning new instance; `add`/`subtract` cancellation to zero; `multiply` by zero returning empty; `dotProduct` efficiency (smaller vector iterated); `toDense` round-trip; `getSparsity`; `normL1`; bounds checking on `get`/`set` |
| `NamedVectorTest` | Name preserved through operations; equality includes name |
| `BatchVectorTest` | Batch construction; iteration; size |

#### `JacksonMessageConverter`

| Test class | Scenarios |
|---|---|
| `JacksonMessageConverterTest` | `supports()` returns true for POJOs, collections, maps, primitives, String; returns false for `byte[]`, `DenseVector`, `ByteBuffer`, `InputStream`; `toBytes` / `fromBytes` round-trip for simple POJO; null input throws `SerializationException`; empty byte array throws; `fromBytes` with `TypeReference` for generic types; `parseToJsonNode`; unknown properties ignored during deserialization; custom ObjectMapper injection; `getPriority` returns -100 |

#### `VectorMessageConverter`

| Test class | Scenarios |
|---|---|
| `VectorMessageConverterTest` | `supports()` returns true for `DenseVector`, `SparseVector`; `toBytes`/`fromBytes` round-trip; handles large vectors; priority is higher than Jackson |

#### `BufferPool`

| Test class | Scenarios |
|---|---|
| `BufferPoolTest` | `acquire` returns buffer >= requested size; pool hit when suitable buffer exists; pool miss allocates new; `release` adds to pool; pool respects `maxPoolSize` (drops when full); `release(null)` is no-op; `acquire(0)` returns empty array; metrics (`getHitCount`, `getMissCount`, etc.) are accurate; concurrent acquire/release thread safety |

#### `ZmqContextHolder`

| Test class | Scenarios |
|---|---|
| `ZmqContextHolderTest` | `initialize` creates context; `getContext` returns valid context; `getContext` after `closeContext` throws `IllegalStateException`; `isAvailable` before init, after init, after close; `closeContext` is idempotent; `getActiveSocketCount` returns -1 when closed; `getContextInfo` format for active and closed states; `destroy` triggers close |

#### `ZmqSecurityConfig`

| Test class | Scenarios |
|---|---|
| `ZmqSecurityConfigTest` | `applyNoSecurity`; `applyPlainSecurity` with valid credentials; `applyCurveSecurity` with and without mutual auth; null config handling |

#### `ZmqSocketFactory`

| Test class | Scenarios |
|---|---|
| `ZmqSocketFactoryTest` | Constructor null-checks; `createSocket` for each socket type (PUB, SUB, REQ, REP, PUSH, PULL, DEALER, ROUTER); socket creation when context unavailable throws; `getSocketTypeName` for known and unknown types; metrics tracking (`getTotalSocketsCreated`, `getSocketCreationStats`); `resetMetrics`; convenience methods delegate correctly; creation with PLAIN vs CURVE vs no security |

---

## Priority 2 -- High (Auto-configuration and template)

### 2.1 `zeromq-autoconfigure`

#### `ZeroMqProperties`

| Test class | Scenarios |
|---|---|
| `ZeroMqPropertiesTest` | Default values for all nested classes (Security, Socket, Vector, Pool, Monitoring, Compute, Named); setter/getter round-trips; validation constraints (`@Min`, `@Max`, `@NotNull`, `@NotBlank`) trigger violations for out-of-range values; enum values (`Mechanism.NONE/PLAIN/CURVE`, `Algorithm.GZIP/LZ4/SNAPPY`) |

#### `ZeroMqAutoConfiguration`

| Test class | Scenarios |
|---|---|
| `ZeroMqAutoConfigurationTest` (Spring Boot test) | All beans are created with default config; `@ConditionalOnMissingBean` allows overrides; `spring.zeromq.enabled=false` disables all beans; `spring.zeromq.vector.enabled=false` skips vector beans; `spring.zeromq.pool.enabled=false` skips pool bean; dev profile creates `ZeroMqDevelopmentConfiguration`; prod profile creates `ZeroMqProductionConfiguration`; CURVE mechanism creates `ZmqZapAuthenticator` |

#### `ZeroMqTemplate`

| Test class | Scenarios |
|---|---|
| `ZeroMqTemplateTest` | Constructor null-checks; `validateEndpoint` rejects empty, null, and invalid-scheme endpoints; `validateTopic` rejects empty/null; `findConverter` selects highest-priority match; `findConverter` throws when no match; `publish` delegates to socket factory and converter; `request` send/receive round-trip (mocked sockets); `push` delegates correctly; `unsubscribe` on unknown ID returns false; `shutdown` closes all active subscriptions; `getOperationStats` tracks counts correctly |

#### `ZeroMqConnectionPool`

| Test class | Scenarios |
|---|---|
| `ZeroMqConnectionPoolTest` | Pool lifecycle (create, borrow, return, destroy); max-size enforcement; idle connection eviction; concurrent borrow/return thread safety |

---

## Priority 3 -- High (Annotation processing layer)

### 3.1 `zeromq-annotations`

#### `ZeroMQPublisherAspect`

| Test class | Scenarios |
|---|---|
| `ZeroMQPublisherAspectTest` | Skips publishing when template is null; executes original method and publishes return value; `evaluateCondition` with SpEL true/false/error; `resolveEndpoint` with property placeholders and SpEL; `resolveTopic` with parameter extraction; `determineMessage` from return value vs named parameter; `transformMessage` via SpEL; async publishing; error handling strategies (LOG_AND_CONTINUE, LOG_AND_RETHROW, IGNORE, RETHROW, CUSTOM); statistics tracking and reset; expression caching |

#### `ZeroMQSubscriberProcessor`

| Test class | Scenarios |
|---|---|
| `ZeroMQSubscriberProcessorTest` | `registerSubscriber` assigns unique IDs; `startSubscriber` / `stopSubscriber` state transitions; start on already-running is idempotent; stop on already-stopped is idempotent; `unregisterSubscriber` stops if running then removes; `getActiveSubscriberIds` reflects current state; `getSubscriberInfo` for existing and missing IDs; `startAllSubscribers` / `stopAllSubscribers`; `destroy` stops and clears all; statistics accuracy |

#### `ZeroMQErrorHandlerRegistry`

| Test class | Scenarios |
|---|---|
| `ZeroMQErrorHandlerRegistryTest` | `registerHandler` with valid name; register with null/empty name throws; register with null handler throws; replacing existing handler logs warning; `getHandler` returns correct handler; `removeHandler` returns true/false; `getHandlerNames`; `clear`; built-in handlers (`LOG_AND_CONTINUE`, `LOG_AND_STOP`, `IGNORE`); `RetryErrorHandler` retries up to max then gives up; retry counter resets after max; `DeadLetterQueueErrorHandler` sends to DLQ endpoint; DLQ with null sender logs warning; `resolveHandler` for all strategy enum values; `registerSubscriberStopper` / `registerMessageReprocessor` / `registerDeadLetterSender` integration; `destroy` shuts down scheduler |

#### `ZeroMQMessageConverterRegistry`

| Test class | Scenarios |
|---|---|
| `ZeroMQMessageConverterRegistryTest` | `addConverter` null throws; add at index; `removeConverter`; `findConverter` returns first match; `findConverter` returns null for unmatched type; `findConverterOptional` returns empty for null type; `getConverterOrThrow` throws with diagnostic message; cache hit on second lookup; cache invalidation on add/remove; `convertToBytes` delegates to found converter; `convertToBytes` null returns empty array; `convertFromBytes` null/empty returns null; `isEmpty` / `size` / `clear`; `getStatistics` |

#### `ZeroMQAnnotationPostProcessor`

| Test class | Scenarios |
|---|---|
| `ZeroMQAnnotationPostProcessorTest` | Discovers `@ZeroMQSubscriber` methods; discovers `@ZeroMQPublisher` methods; ignores unannotated methods; registers with subscriber processor |

#### `ZeroMQMessageListenerContainerFactory`

| Test class | Scenarios |
|---|---|
| `ZeroMQMessageListenerContainerFactoryTest` | Creates containers with correct configuration; applies default concurrency |

---

## Priority 4 -- Medium (Compute module -- pure algorithms)

### 4.1 `zeromq-compute` -- Scientific computing

These are pure functions with well-defined mathematical properties, ideal for testing.

#### `FFTProcessor`

| Test class | Scenarios |
|---|---|
| `FFTProcessorTest` | Forward FFT of known signal (e.g., single frequency sine); inverse FFT recovers original; forward then inverse is identity (within tolerance); DC component; Parseval's theorem (energy preservation); non-power-of-two length throws; mismatched real/imag lengths throws; length-1 and length-2 edge cases |

#### `StatisticalCompute`

| Test class | Scenarios |
|---|---|
| `StatisticalComputeTest` | `mean` of known values; mean of empty/null returns 0; `variance` of constant array is 0; variance of known dataset; `covariance` of identical arrays equals variance; covariance of independent data near 0; `pearsonCorrelation` of perfectly correlated data is 1.0; anti-correlated is -1.0; uncorrelated near 0; null arrays throw; mismatched lengths throw; numerical stability with large offsets (Kahan/Welford advantage) |

#### `LinearAlgebra`

| Test class | Scenarios |
|---|---|
| `LinearAlgebraTest` | `multiplyMatrixVector` identity matrix; known 2x2 and 3x3 cases; dimension mismatch throws; null inputs throw; `solveLinearSystem` identity system; known 2x2 system; singular matrix throws; large system uses blocking path (verify correctness for matrix > 64x64) |

### 4.2 `zeromq-compute` -- Engine infrastructure

#### `OptimizedCpuComputeEngine` / `MultiThreadedEngine`

| Test class | Scenarios |
|---|---|
| `CpuComputeEngineTest` | Task submission and result retrieval; concurrent task execution; shutdown behavior |

#### `VectorizedOperations`

| Test class | Scenarios |
|---|---|
| `VectorizedOperationsTest` | Vector addition, dot product, scale operations using Java Vector API; fallback behavior when API unavailable; correctness against naive implementations |

#### `DistributedComputeService`

| Test class | Scenarios |
|---|---|
| `DistributedComputeServiceTest` | Task routing to correct engine; result aggregation; timeout handling |

---

## Priority 5 -- Low (Examples and sample app)

The `zeromq-examples` and `sample-app` modules are demonstration code. Testing them is
lower priority, but a basic smoke test for each example class would prevent regressions.

| Test class | Scenarios |
|---|---|
| `PubSubExampleTest` | Wiring and basic execution without exceptions |
| `RequestReplyExampleTest` | Basic execution |
| `PushPullExampleTest` | Basic execution |

---

## Cross-Cutting Test Categories

### Integration tests

| Test class | Scope |
|---|---|
| `ZeroMqAutoConfigurationIT` | Full Spring context loads with default properties; beans wired correctly |
| `AnnotationProcessingIT` | `@EnableZeroMQ` + `@ZeroMQSubscriber` + `@ZeroMQPublisher` end-to-end |
| `PubSubIntegrationIT` | Publish/subscribe with inproc:// transport (no network) |
| `ReqRepIntegrationIT` | Request/reply with inproc:// transport |

### Concurrency / thread-safety tests

| Test class | Scope |
|---|---|
| `BufferPoolConcurrencyTest` | Concurrent acquire/release from multiple threads |
| `ZmqContextHolderConcurrencyTest` | Concurrent `getContext` / `closeContext` |
| `SubscriberProcessorConcurrencyTest` | Concurrent register/start/stop |

### Edge case / error path tests

| Test class | Scope |
|---|---|
| `SerializationExceptionTest` | Exception message formatting; cause chaining |
| `ZeroMQExceptionTest` | Exception hierarchy; message propagation |
| `SecurityExceptionTest` | Exception details |

---

## Recommended Execution Order

1. **Start with Priority 1** (`zeromq-core`) -- these are zero-dependency unit tests that
   will immediately validate the foundational data structures and converters. ~15 test
   classes, estimated ~150 test methods.

2. **Then Priority 3** (`zeromq-annotations`) -- the annotation processing layer has the
   most complex logic with error handling, SpEL evaluation, and lifecycle management.
   ~6 test classes, estimated ~80 test methods.

3. **Then Priority 2** (`zeromq-autoconfigure`) -- Spring Boot auto-configuration tests
   require `@SpringBootTest` and test slices. ~5 test classes, estimated ~50 test methods.

4. **Then Priority 4** (`zeromq-compute`) -- mathematical correctness tests for the
   scientific computing module. ~6 test classes, estimated ~60 test methods.

5. **Finally cross-cutting** integration and concurrency tests. ~8 test classes, estimated
   ~40 test methods.

**Total estimated:** ~40 test classes, ~380 test methods.

---

## Test Infrastructure Notes

- All test dependencies are already declared in the POMs (JUnit 5, Mockito, AssertJ,
  Awaitility, Spring Test).
- The Maven Surefire plugin is configured with `--enable-preview` and
  `--add-modules=jdk.incubator.vector` for Java 25 compatibility.
- Use `inproc://` transport for integration tests to avoid port conflicts in CI.
- Use `@SpringBootTest` sparingly -- prefer plain unit tests with Mockito where possible.
- Mark slow integration tests with `@Tag("integration")` for selective execution.
