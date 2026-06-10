package com.example.zeromq.autoconfig;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.zeromq.core.ByteArrayMessageConverter;
import com.example.zeromq.core.ZmqContextHolder;
import com.example.zeromq.core.ZmqSecurityConfig;
import com.example.zeromq.core.ZmqSocketFactory;
import java.io.IOException;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Sustained-throughput benchmark for the PUSH/PULL hot path.
 *
 * <p>Pushes {@code zeromq.benchmark.messages} small raw payloads (default one million) from {@code
 * zeromq.benchmark.producers} threads through a single shared PUSH channel to an in-JVM PULL
 * consumer over loopback TCP, then asserts that every message arrived and that the end-to-end rate
 * meets {@code zeromq.benchmark.minRate} messages/second.
 *
 * <p>The default gate is deliberately conservative (100k msg/s) so slow CI machines do not flake;
 * run with {@code -Dzeromq.benchmark.minRate=1000000} to enforce the 1M msg/s target on sized
 * hardware. The measured rate is always printed for tracking.
 */
@Timeout(300)
class ThroughputBenchmarkTest {

  private static final Logger log = LoggerFactory.getLogger(ThroughputBenchmarkTest.class);

  private static final int MESSAGE_COUNT =
      Integer.getInteger("zeromq.benchmark.messages", 1_000_000);
  private static final int PRODUCER_THREADS =
      Integer.getInteger(
          "zeromq.benchmark.producers",
          Math.max(2, Runtime.getRuntime().availableProcessors() - 1));
  private static final int PAYLOAD_BYTES = Integer.getInteger("zeromq.benchmark.payloadBytes", 32);
  private static final long MIN_RATE = Long.getLong("zeromq.benchmark.minRate", 100_000L);

  private ZmqContextHolder contextHolder;
  private ZeroMqTemplate template;

  @BeforeEach
  void setUp() {
    contextHolder = new ZmqContextHolder(2);
    contextHolder.initialize();
    ZeroMqProperties properties = new ZeroMqProperties();
    properties.getSocket().setSendTimeout(Duration.ofSeconds(10));
    properties.getSocket().setReceivePollInterval(Duration.ofMillis(20));
    template =
        new ZeroMqTemplate(
            new ZmqSocketFactory(contextHolder, new ZmqSecurityConfig()),
            List.of(new ByteArrayMessageConverter()),
            properties);
  }

  @AfterEach
  void tearDown() {
    template.shutdown();
    contextHolder.closeContext();
  }

  @Test
  void sustainsConfiguredPushPullRate() throws Exception {
    String endpoint = freeEndpoint();
    LongAdder received = new LongAdder();
    CountDownLatch done = new CountDownLatch(1);

    template.pull(
        endpoint,
        byte[].class,
        payload -> {
          received.increment();
          if (received.sum() >= MESSAGE_COUNT) {
            done.countDown();
          }
        });

    byte[] payload = new byte[PAYLOAD_BYTES];
    int perProducer = MESSAGE_COUNT / PRODUCER_THREADS;
    int remainder = MESSAGE_COUNT % PRODUCER_THREADS;

    Thread[] producers = new Thread[PRODUCER_THREADS];
    long start = System.nanoTime();
    for (int t = 0; t < PRODUCER_THREADS; t++) {
      final int count = perProducer + (t == 0 ? remainder : 0);
      producers[t] =
          Thread.ofPlatform()
              .name("benchmark-producer-" + t)
              .start(
                  () -> {
                    for (int i = 0; i < count; i++) {
                      template.push(endpoint, payload);
                    }
                  });
    }
    for (Thread producer : producers) {
      producer.join();
    }

    boolean completed = done.await(240, TimeUnit.SECONDS);
    long elapsedNanos = System.nanoTime() - start;

    double seconds = elapsedNanos / 1_000_000_000.0;
    long rate = Math.round(received.sum() / seconds);
    log.info(
        "component=throughput-benchmark messages={} producers={} payloadBytes={} elapsedMs={} rateMsgPerSec={}",
        received.sum(),
        PRODUCER_THREADS,
        PAYLOAD_BYTES,
        Math.round(seconds * 1000),
        rate);

    assertThat(completed).as("all %s messages delivered", MESSAGE_COUNT).isTrue();
    assertThat(received.sum()).isEqualTo(MESSAGE_COUNT);
    assertThat(rate)
        .as("end-to-end throughput (msg/s); gate configured via -Dzeromq.benchmark.minRate")
        .isGreaterThanOrEqualTo(MIN_RATE);
  }

  private static String freeEndpoint() {
    try (ServerSocket socket = new ServerSocket(0)) {
      return "tcp://127.0.0.1:" + socket.getLocalPort();
    } catch (IOException e) {
      throw new IllegalStateException("No free port available", e);
    }
  }
}
