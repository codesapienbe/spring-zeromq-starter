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
import org.testcontainers.Testcontainers;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.images.builder.ImageFromDockerfile;

/**
 * External load test: a containerized ZeroMQ client (pyzmq) sends messages across the Docker
 * network boundary into this library's PULL consumer, proving interoperability and measuring ingest
 * throughput from a real remote peer rather than an in-JVM producer.
 *
 * <p>Requires a Docker daemon and network access to pull {@code python:3.12-slim} and install
 * {@code pyzmq} at image-build time; the test is skipped automatically when Docker is absent.
 *
 * <p>Tunables: {@code zeromq.container.messages} (default 1,000,000) and {@code
 * zeromq.container.minRate} (default 50k msg/s — container virtualization overhead varies widely
 * between hosts; raise it via {@code -Dzeromq.container.minRate=1000000} on sized hardware).
 */
@Timeout(600)
@org.testcontainers.junit.jupiter.Testcontainers(disabledWithoutDocker = true)
class ContainerizedLoadTest {

  private static final Logger log = LoggerFactory.getLogger(ContainerizedLoadTest.class);

  private static final int MESSAGE_COUNT =
      Integer.getInteger("zeromq.container.messages", 1_000_000);
  private static final int PAYLOAD_BYTES = Integer.getInteger("zeromq.container.payloadBytes", 32);
  private static final long MIN_RATE = Long.getLong("zeromq.container.minRate", 50_000L);

  private static final String PUSH_CLIENT_SCRIPT =
      """
            import os, time, zmq
            count = int(os.environ["MSG_COUNT"])
            payload = b"x" * int(os.environ["PAYLOAD_BYTES"])
            endpoint = os.environ["TARGET_ENDPOINT"]
            ctx = zmq.Context()
            sock = ctx.socket(zmq.PUSH)
            sock.set_hwm(100000)
            sock.connect(endpoint)
            start = time.time()
            for _ in range(count):
                sock.send(payload)
            sock.close(linger=30000)
            ctx.term()
            print(f"sent {count} messages in {time.time() - start:.2f}s", flush=True)
            """;

  private ZmqContextHolder contextHolder;
  private ZeroMqTemplate template;

  @BeforeEach
  void setUp() {
    contextHolder = new ZmqContextHolder(2);
    contextHolder.initialize();
    ZeroMqProperties properties = new ZeroMqProperties();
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
  void ingestsExternalContainerLoadWithoutLoss() throws Exception {
    int port = freePort();
    LongAdder received = new LongAdder();
    CountDownLatch done = new CountDownLatch(1);

    template.pull(
        "tcp://0.0.0.0:" + port,
        byte[].class,
        payload -> {
          received.increment();
          if (received.sum() >= MESSAGE_COUNT) {
            done.countDown();
          }
        });

    Testcontainers.exposeHostPorts(port);

    long start = System.nanoTime();
    try (GenericContainer<?> pusher =
        new GenericContainer<>(
                new ImageFromDockerfile("zeromq-pyzmq-pusher", false)
                    .withDockerfileFromBuilder(
                        builder ->
                            builder
                                .from("python:3.12-slim")
                                .run("pip install --no-cache-dir pyzmq")
                                .build()))
            .withAccessToHost(true)
            .withEnv("MSG_COUNT", String.valueOf(MESSAGE_COUNT))
            .withEnv("PAYLOAD_BYTES", String.valueOf(PAYLOAD_BYTES))
            .withEnv("TARGET_ENDPOINT", "tcp://host.testcontainers.internal:" + port)
            .withCommand("python", "-u", "-c", PUSH_CLIENT_SCRIPT)) {
      pusher.start();

      boolean completed = done.await(540, TimeUnit.SECONDS);
      long elapsedNanos = System.nanoTime() - start;
      double seconds = elapsedNanos / 1_000_000_000.0;
      long rate = Math.round(received.sum() / seconds);
      log.info(
          "component=containerized-load-test messages={} payloadBytes={} elapsedMs={} rateMsgPerSec={}",
          received.sum(),
          PAYLOAD_BYTES,
          Math.round(seconds * 1000),
          rate);

      assertThat(completed).as("all %s containerized messages delivered", MESSAGE_COUNT).isTrue();
      assertThat(received.sum()).isEqualTo(MESSAGE_COUNT);
      assertThat(rate)
          .as("containerized ingest throughput (msg/s); gate via -Dzeromq.container.minRate")
          .isGreaterThanOrEqualTo(MIN_RATE);
    }
  }

  private static int freePort() {
    try (ServerSocket socket = new ServerSocket(0)) {
      return socket.getLocalPort();
    } catch (IOException e) {
      throw new IllegalStateException("No free port available", e);
    }
  }
}
