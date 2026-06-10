# Spring ZeroMQ Starter

A Spring Boot starter for **broker-less, high-throughput messaging** on ZeroMQ (JeroMQ) with
CURVE encryption. No external broker, no additional database: services connect to each other
directly over TCP.

The library is focused on one goal: **sustained million-messages-per-second class throughput**
with bounded back-pressure, verified by an in-repo benchmark suite.

## Measured throughput

The repository gate test (`ThroughputBenchmarkTest`) pushes 1,000,000 raw 32-byte messages
through one PUSH/PULL channel over loopback TCP and asserts the end-to-end rate:

| Producers | Measured rate (4 vCPU Linux container, JDK 21) |
|---|---|
| 1 | ~1.49M msg/s |
| 2 | ~1.32M msg/s |
| 4 | ~1.28M msg/s |

Numbers vary with hardware, payload size and serialization; always re-measure on your target
machines (`-Dzeromq.benchmark.minRate=1000000` makes the build fail below 1M msg/s). JSON
payloads are slower than raw `byte[]` — serialization, not the transport, becomes the limit.

## Requirements

- JDK 21+
- No broker, no database, no other services

## Modules

| Module | Contents |
|---|---|
| `zeromq-core` | ZContext lifecycle, socket factory, NONE/PLAIN/CURVE security, ZAP authenticator, CURVE key generation, message converter SPI (`byte[]` pass-through + Jackson JSON) |
| `zeromq-autoconfigure` | `ZeroMqTemplate` (the API), the channel engine, `spring.zeromq.*` properties, Spring Boot auto-configuration |
| `zeromq-spring-boot-starter` | Aggregator jar applications depend on |

## Quick start

```xml
<dependency>
    <groupId>com.example</groupId>
    <artifactId>zeromq-spring-boot-starter</artifactId>
    <version>0.1.0-SNAPSHOT</version>
</dependency>
```

Inject `ZeroMqTemplate` and pick a pattern:

```java
// PUSH/PULL — load-balanced work distribution with back-pressure (the fastest path)
template.pull("tcp://0.0.0.0:5555", byte[].class, payload -> process(payload));
template.push("tcp://worker-host:5555", payloadBytes);

// Request/Reply — pipelined DEALER/ROUTER with correlation ids, sync or async
template.reply("tcp://0.0.0.0:5556", request -> handle(request));
byte[] response = template.request("tcp://service-host:5556", request, byte[].class);
CompletableFuture<byte[]> future = template.requestAsync("tcp://service-host:5556", request, byte[].class);

// PUB/SUB — fan-out, fire-and-forget (ZeroMQ drops for slow/absent subscribers)
template.subscribe("tcp://pub-host:5557", "v1.orders", Order.class, this::onOrder);
template.publish("tcp://0.0.0.0:5557", "v1.orders", order);
```

Any POJO is serialized as JSON via Jackson; `byte[]` payloads bypass serialization entirely —
use them on hot paths.

## How it stays fast

- **One long-lived socket per endpoint**, created on first use and reused for the life of the
  application. No per-message socket creation, connection setup or teardown.
- **Pipelined request/reply**: a DEALER socket with 8-byte correlation-id frames carries any
  number of concurrent in-flight requests per endpoint; the ROUTER reply server dispatches
  handlers to a worker pool (virtual threads by default) so a slow handler never stalls the
  socket.
- **Zero-copy `byte[]` path**: the highest-priority converter passes raw payloads through
  untouched.
- **Bounded back-pressure**: ZeroMQ high-water-marks plus a configurable send timeout. When a
  queue is full, producers block briefly and then fail fast with `ZeroMQException` — the system
  degrades loudly instead of buffering until it falls over.
- **Single-owner sockets**: each inbound socket lives entirely on its own consumer thread;
  outbound sockets are lock-guarded. No socket is ever shared across threads unprotected.

## Configuration

```yaml
spring:
  zeromq:
    enabled: true
    io-threads: 2                      # ZContext I/O threads; size up for >1 GB/s traffic
    socket:
      send-high-water-mark: 100000
      receive-high-water-mark: 100000
      send-timeout: 2s                 # block this long at HWM, then fail (back-pressure)
      receive-poll-interval: 100ms
      linger: 1s
    request:
      timeout: 5s
    reply:
      worker-threads: 0                # 0 = virtual threads (recommended)
    security:
      mechanism: NONE                  # NONE | PLAIN | CURVE
      profile: dev                     # dev | test | prod  (prod REQUIRES CURVE; startup fails otherwise)
      curve:
        server-public-key: ...
        server-secret-key: ...
        client-public-key: ...
        client-secret-key: ...
```

Generate CURVE key pairs with `ZAuthKeyGenerator.generateKeyPair()`. Secret keys are never
logged.

## Testing and benchmarks

```bash
mvn clean install                  # build + unit/integration tests + throughput gate
mvn -pl zeromq-autoconfigure test -Dtest=ThroughputBenchmarkTest \
    -Dzeromq.benchmark.messages=1000000 \
    -Dzeromq.benchmark.minRate=1000000   # enforce the 1M msg/s gate (sized hardware)
```

`ContainerizedLoadTest` runs when a Docker daemon is available: Testcontainers builds a
`python:3.12-slim` + `pyzmq` image whose containerized client pushes one million messages
across the Docker network boundary into the library's PULL consumer, asserting zero loss and
reporting the ingest rate (`-Dzeromq.container.messages`, `-Dzeromq.container.minRate`). It is
skipped automatically when Docker is absent.

Metrics: with Micrometer on the classpath the template publishes `zeromq.messages.sent` and
`zeromq.messages.received`.

## Semantics and limits — read before adopting

- **Broker-less means no persistence.** Messages live in in-memory socket buffers. If a peer is
  down past the high-water-mark, PUSH producers block then fail; PUB messages are dropped
  silently (ZeroMQ design). If you need durable replay, put your own store in front.
- **Delivery is at-most-once on PUB/SUB and at-least-once-style on PUSH/PULL only while peers
  are up.** For end-to-end guarantees, add idempotent message ids at the application level.
- **Endpoints are static configuration.** There is no service discovery; in Kubernetes, point
  channels at Services.
- **Throughput ≠ free latency.** A sustained ingest rate of 1M msg/s requires consumers that
  also process 1M msg/s, or queues will reach the high-water-mark and back-pressure will engage
  by design.

## License

Apache License 2.0 — see [LICENSE](LICENSE).
