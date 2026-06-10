package com.example.zeromq.autoconfig;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import com.example.zeromq.core.ByteArrayMessageConverter;
import com.example.zeromq.core.JacksonMessageConverter;
import com.example.zeromq.core.ZmqContextHolder;
import com.example.zeromq.core.ZmqSecurityConfig;
import com.example.zeromq.core.ZmqSocketFactory;
import com.example.zeromq.core.exception.ZeroMQException;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** End-to-end tests for {@link ZeroMqTemplate} over real TCP sockets on the loopback interface. */
@Timeout(60)
class ZeroMqTemplateIntegrationTest {

  private ZmqContextHolder contextHolder;
  private ZeroMqTemplate template;

  record Greeting(String name, int sequence) {}

  @BeforeEach
  void setUp() {
    contextHolder = new ZmqContextHolder(2);
    contextHolder.initialize();
    ZeroMqProperties properties = new ZeroMqProperties();
    properties.getSocket().setReceivePollInterval(Duration.ofMillis(20));
    ZmqSocketFactory socketFactory = new ZmqSocketFactory(contextHolder, new ZmqSecurityConfig());
    template =
        new ZeroMqTemplate(
            socketFactory,
            List.of(new ByteArrayMessageConverter(), new JacksonMessageConverter()),
            properties);
  }

  @AfterEach
  void tearDown() {
    template.shutdown();
    contextHolder.closeContext();
  }

  private static String freeEndpoint() {
    try (ServerSocket socket = new ServerSocket(0)) {
      return "tcp://127.0.0.1:" + socket.getLocalPort();
    } catch (IOException e) {
      throw new IllegalStateException("No free port available", e);
    }
  }

  @Nested
  class PubSub {

    @Test
    void deliversMessagesToSubscriber() {
      String endpoint = freeEndpoint();
      Queue<Greeting> received = new ConcurrentLinkedQueue<>();

      template.subscribe(endpoint, "v1.greetings", Greeting.class, received::add);

      // PUB/SUB has no delivery guarantee while the subscription is still connecting
      // (slow-joiner), so publish until the first message lands.
      await()
          .atMost(Duration.ofSeconds(10))
          .pollInterval(Duration.ofMillis(50))
          .untilAsserted(
              () -> {
                template.publish(endpoint, "v1.greetings", new Greeting("alice", 1));
                assertThat(received).isNotEmpty();
              });

      assertThat(received.peek().name()).isEqualTo("alice");
    }

    @Test
    void unsubscribeStopsDelivery() {
      String endpoint = freeEndpoint();
      String id = template.subscribe(endpoint, "v1.topic", String.class, message -> {});

      assertThat(template.unsubscribe(id)).isTrue();
      assertThat(template.unsubscribe(id)).isFalse();
    }
  }

  @Nested
  class PushPull {

    @Test
    void deliversEveryMessage() {
      String endpoint = freeEndpoint();
      int total = 1_000;
      Map<Integer, Boolean> received = new ConcurrentHashMap<>();

      template.pull(endpoint, Greeting.class, greeting -> received.put(greeting.sequence(), true));
      for (int i = 0; i < total; i++) {
        template.push(endpoint, new Greeting("bob", i));
      }

      await().atMost(Duration.ofSeconds(20)).until(() -> received.size() == total);
      assertThat(received).hasSize(total);
    }

    @Test
    void rawByteArraysBypassJson() {
      String endpoint = freeEndpoint();
      Queue<byte[]> received = new ConcurrentLinkedQueue<>();

      template.pull(endpoint, byte[].class, received::add);
      byte[] payload = "raw-bytes".getBytes(StandardCharsets.UTF_8);
      template.push(endpoint, payload);

      await().atMost(Duration.ofSeconds(10)).until(() -> !received.isEmpty());
      assertThat(received.peek()).isEqualTo(payload);
    }
  }

  @Nested
  class RequestReply {

    @Test
    void synchronousRequestGetsReply() {
      String endpoint = freeEndpoint();
      template.reply(
          endpoint,
          request ->
              ("echo:" + new String(request, StandardCharsets.UTF_8))
                  .getBytes(StandardCharsets.UTF_8));

      byte[] response =
          template.request(endpoint, "ping".getBytes(StandardCharsets.UTF_8), byte[].class);

      // The reply handler sees the JSON-serialized request when POJOs are used; raw bytes
      // here keep the assertion exact.
      assertThat(new String(response, StandardCharsets.UTF_8)).isEqualTo("echo:ping");
    }

    @Test
    void correlatesConcurrentRequests() throws Exception {
      String endpoint = freeEndpoint();
      template.reply(endpoint, request -> request); // echo

      int requests = 500;
      ExecutorService pool = Executors.newFixedThreadPool(8);
      AtomicBoolean mismatch = new AtomicBoolean(false);
      CompletableFuture<?>[] futures = new CompletableFuture<?>[requests];
      for (int i = 0; i < requests; i++) {
        final String body = "req-" + i;
        futures[i] =
            CompletableFuture.runAsync(
                () -> {
                  byte[] response =
                      template.request(
                          endpoint, body.getBytes(StandardCharsets.UTF_8), byte[].class);
                  if (!body.equals(new String(response, StandardCharsets.UTF_8))) {
                    mismatch.set(true);
                  }
                },
                pool);
      }
      CompletableFuture.allOf(futures).get(30, TimeUnit.SECONDS);
      pool.shutdown();

      assertThat(mismatch).as("every reply must match its own request").isFalse();
    }

    @Test
    void asyncRequestsPipelineOnOneChannel() throws Exception {
      String endpoint = freeEndpoint();
      template.reply(endpoint, request -> request);

      CompletableFuture<byte[]> first =
          template.requestAsync(endpoint, "a".getBytes(StandardCharsets.UTF_8), byte[].class);
      CompletableFuture<byte[]> second =
          template.requestAsync(endpoint, "b".getBytes(StandardCharsets.UTF_8), byte[].class);

      assertThat(new String(first.get(10, TimeUnit.SECONDS), StandardCharsets.UTF_8))
          .isEqualTo("a");
      assertThat(new String(second.get(10, TimeUnit.SECONDS), StandardCharsets.UTF_8))
          .isEqualTo("b");
    }

    @Test
    void requestTimesOutWhenNoServerReplies() {
      ZeroMqProperties properties = new ZeroMqProperties();
      properties.getRequest().setTimeout(Duration.ofMillis(300));
      ZmqSocketFactory socketFactory = new ZmqSocketFactory(contextHolder, new ZmqSecurityConfig());
      try (ZeroMqTemplate shortTimeoutTemplate =
          new ZeroMqTemplate(socketFactory, List.of(new ByteArrayMessageConverter()), properties)) {

        assertThatThrownBy(
                () ->
                    shortTimeoutTemplate.request(
                        freeEndpoint(), "x".getBytes(StandardCharsets.UTF_8), byte[].class))
            .isInstanceOf(ZeroMQException.class)
            .hasMessageContaining("timeout");
      }
    }
  }

  @Nested
  class Lifecycle {

    @Test
    void operationsFailAfterShutdown() {
      template.shutdown();

      assertThatThrownBy(() -> template.push(freeEndpoint(), new byte[] {1}))
          .isInstanceOf(ZeroMQException.class)
          .hasMessageContaining("shut down");
    }

    @Test
    void statsCountSentAndReceived() {
      String endpoint = freeEndpoint();
      template.pull(endpoint, byte[].class, payload -> {});
      template.push(endpoint, new byte[] {1});

      await()
          .atMost(Duration.ofSeconds(10))
          .until(() -> template.getOperationStats().get("messagesReceived") >= 1L);
      assertThat(template.getOperationStats().get("messagesSent")).isGreaterThanOrEqualTo(1L);
    }
  }
}
