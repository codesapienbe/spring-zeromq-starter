package com.example.zeromq.autoconfig;

import com.example.zeromq.autoconfig.engine.ReceiveLoop;
import com.example.zeromq.autoconfig.engine.ReplyServer;
import com.example.zeromq.autoconfig.engine.RequestChannel;
import com.example.zeromq.autoconfig.engine.SendChannel;
import com.example.zeromq.core.MessageConverter;
import com.example.zeromq.core.ZmqSecurityConfig;
import com.example.zeromq.core.ZmqSocketFactory;
import com.example.zeromq.core.exception.ZeroMQException;
import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.MeterRegistry;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.zeromq.ZMQ;

/**
 * High-throughput, thread-safe entry point for all ZeroMQ messaging patterns.
 *
 * <p>The template never creates a socket per operation. Each endpoint gets one long-lived channel
 * on first use — a {@link SendChannel} for PUSH/PUB, a pipelined DEALER {@link RequestChannel} for
 * requests, a ROUTER {@link ReplyServer} with a worker pool for replies, and a dedicated {@link
 * ReceiveLoop} thread per subscription or puller. Back-pressure comes from ZeroMQ high-water-marks
 * plus the configured send timeout: producers block briefly, then fail fast with a {@link
 * ZeroMQException} rather than buffer without bound.
 *
 * <p>Supported patterns:
 *
 * <ul>
 *   <li>PUB/SUB — {@link #publish} / {@link #subscribe}. PUB drops for slow subscribers per ZeroMQ
 *       semantics; treat it as fire-and-forget.
 *   <li>PUSH/PULL — {@link #push} / {@link #pull}. Load-balanced, blocking back-pressure.
 *   <li>Request/Reply — {@link #request} / {@link #requestAsync} / {@link #reply}. DEALER/ROUTER
 *       with correlation ids, so any number of requests are in flight concurrently.
 * </ul>
 *
 * @author Spring ZeroMQ Team
 * @since 0.1.0
 */
public class ZeroMqTemplate implements AutoCloseable {

  private static final Logger log = LoggerFactory.getLogger(ZeroMqTemplate.class);
  private static final Duration LOOP_POLL = Duration.ofMillis(1);

  private final ZmqSocketFactory socketFactory;
  private final List<MessageConverter> messageConverters;
  private final ZeroMqProperties properties;

  private final ConcurrentHashMap<String, SendChannel> pushChannels = new ConcurrentHashMap<>();
  private final ConcurrentHashMap<String, SendChannel> pubChannels = new ConcurrentHashMap<>();
  private final ConcurrentHashMap<String, RequestChannel> requestChannels =
      new ConcurrentHashMap<>();
  private final ConcurrentHashMap<String, ReceiveLoop> consumers = new ConcurrentHashMap<>();
  private final CopyOnWriteArrayList<ReplyServer> replyServers = new CopyOnWriteArrayList<>();
  private final ConcurrentHashMap<Class<?>, MessageConverter> converterCache =
      new ConcurrentHashMap<>();

  private final LongAdder messagesSent = new LongAdder();
  private final LongAdder messagesReceived = new LongAdder();
  private volatile boolean closed;

  /**
   * Create a template.
   *
   * @param socketFactory factory used to create security-configured sockets
   * @param messageConverters converters, highest {@link MessageConverter#getPriority()} wins
   * @param properties engine configuration
   * @param meterRegistry optional Micrometer registry; when present the template binds {@code
   *     zeromq.messages.sent} and {@code zeromq.messages.received} counters
   */
  public ZeroMqTemplate(
      ZmqSocketFactory socketFactory,
      List<MessageConverter> messageConverters,
      ZeroMqProperties properties,
      MeterRegistry meterRegistry) {
    this.socketFactory = Objects.requireNonNull(socketFactory, "Socket factory must not be null");
    this.messageConverters =
        Objects.requireNonNull(messageConverters, "Converters must not be null");
    this.properties = Objects.requireNonNull(properties, "Properties must not be null");
    if (meterRegistry != null) {
      FunctionCounter.builder("zeromq.messages.sent", messagesSent, LongAdder::doubleValue)
          .description("Messages sent through ZeroMqTemplate")
          .register(meterRegistry);
      FunctionCounter.builder("zeromq.messages.received", messagesReceived, LongAdder::doubleValue)
          .description("Messages received through ZeroMqTemplate")
          .register(meterRegistry);
    }
    log.info("ZeroMQ template initialized with {} message converters", messageConverters.size());
  }

  /** Convenience constructor without metrics. */
  public ZeroMqTemplate(
      ZmqSocketFactory socketFactory,
      List<MessageConverter> messageConverters,
      ZeroMqProperties properties) {
    this(socketFactory, messageConverters, properties, null);
  }

  // ========== PUB/SUB ==========

  /**
   * Publish a message on a topic. The PUB socket binds {@code endpoint} on first use and stays
   * open; subsequent publishes reuse it. Delivery is fire-and-forget: ZeroMQ drops messages for
   * absent or slow subscribers.
   */
  public void publish(String endpoint, String topic, Object message) {
    publish(endpoint, topic, message, null);
  }

  /** Publish with CURVE security. See {@link #publish(String, String, Object)}. */
  public void publish(
      String endpoint, String topic, Object message, ZmqSecurityConfig.CurveConfig curve) {
    validateEndpoint(endpoint);
    validateTopic(topic);
    Objects.requireNonNull(message, "Message must not be null");
    ensureOpen();

    byte[] payload = toBytes(message);
    SendChannel channel =
        pubChannels.computeIfAbsent(
            channelKey(endpoint, curve),
            key -> {
              ZMQ.Socket socket =
                  newConfiguredSocket(ZMQ.PUB, curve, properties.getSocket().getSendTimeout());
              socket.bind(endpoint);
              log.info("component=zeromq-template event=pub-channel-created endpoint={}", endpoint);
              return new SendChannel(socket, endpoint);
            });
    channel.send(topic.getBytes(StandardCharsets.UTF_8), payload);
    messagesSent.increment();
  }

  /**
   * Subscribe to a topic. A dedicated consumer thread connects a SUB socket to {@code endpoint} and
   * invokes {@code handler} for every message.
   *
   * @return a subscription id for {@link #unsubscribe(String)}
   */
  public <T> String subscribe(
      String endpoint, String topic, Class<T> messageType, Consumer<T> handler) {
    return subscribe(endpoint, topic, messageType, handler, null);
  }

  /** Subscribe with CURVE security. See {@link #subscribe(String, String, Class, Consumer)}. */
  public <T> String subscribe(
      String endpoint,
      String topic,
      Class<T> messageType,
      Consumer<T> handler,
      ZmqSecurityConfig.CurveConfig curve) {
    validateEndpoint(endpoint);
    validateTopic(topic);
    Objects.requireNonNull(handler, "Handler must not be null");
    ensureOpen();

    String id = "sub-" + UUID.randomUUID();
    ReceiveLoop loop =
        new ReceiveLoop(
            "zeromq-sub-" + endpoint,
            () -> {
              ZMQ.Socket socket =
                  newConfiguredSocket(
                      ZMQ.SUB, curve, properties.getSocket().getReceivePollInterval());
              socket.connect(endpoint);
              socket.subscribe(topic.getBytes(StandardCharsets.UTF_8));
              return socket;
            },
            true,
            (topicFrame, payload) -> {
              messagesReceived.increment();
              handler.accept(fromBytes(payload, messageType));
            });
    consumers.put(id, loop);
    return id;
  }

  /**
   * Stop a subscription created by {@link #subscribe}.
   *
   * @return true if the subscription existed
   */
  public boolean unsubscribe(String subscriptionId) {
    ReceiveLoop loop = consumers.remove(subscriptionId);
    if (loop != null) {
      loop.stop();
      return true;
    }
    return false;
  }

  // ========== PUSH/PULL ==========

  /**
   * Push a message for load-balanced distribution to pullers. The PUSH socket connects to {@code
   * endpoint} on first use and stays open. When the high-water-mark is reached the call blocks up
   * to the configured send timeout, then throws — that is the back-pressure signal.
   */
  public void push(String endpoint, Object message) {
    push(endpoint, message, null);
  }

  /** Push with CURVE security. See {@link #push(String, Object)}. */
  public void push(String endpoint, Object message, ZmqSecurityConfig.CurveConfig curve) {
    validateEndpoint(endpoint);
    Objects.requireNonNull(message, "Message must not be null");
    ensureOpen();

    byte[] payload = toBytes(message);
    SendChannel channel =
        pushChannels.computeIfAbsent(
            channelKey(endpoint, curve),
            key -> {
              ZMQ.Socket socket =
                  newConfiguredSocket(ZMQ.PUSH, curve, properties.getSocket().getSendTimeout());
              socket.connect(endpoint);
              log.info(
                  "component=zeromq-template event=push-channel-created endpoint={}", endpoint);
              return new SendChannel(socket, endpoint);
            });
    channel.send(payload);
    messagesSent.increment();
  }

  /**
   * Start pulling messages. A dedicated consumer thread binds a PULL socket to {@code endpoint} and
   * invokes {@code handler} for every message. The handler runs on the consumer thread: keep it
   * fast, or hand work off to your own executor.
   *
   * @return a puller id for {@link #stopPull(String)}
   */
  public <T> String pull(String endpoint, Class<T> messageType, Consumer<T> handler) {
    return pull(endpoint, messageType, handler, null);
  }

  /** Pull with CURVE security. See {@link #pull(String, Class, Consumer)}. */
  public <T> String pull(
      String endpoint,
      Class<T> messageType,
      Consumer<T> handler,
      ZmqSecurityConfig.CurveConfig curve) {
    validateEndpoint(endpoint);
    Objects.requireNonNull(handler, "Handler must not be null");
    ensureOpen();

    String id = "pull-" + UUID.randomUUID();
    ReceiveLoop loop =
        new ReceiveLoop(
            "zeromq-pull-" + endpoint,
            () -> {
              ZMQ.Socket socket =
                  newConfiguredSocket(
                      ZMQ.PULL, curve, properties.getSocket().getReceivePollInterval());
              socket.bind(endpoint);
              return socket;
            },
            false,
            (topicFrame, payload) -> {
              messagesReceived.increment();
              handler.accept(fromBytes(payload, messageType));
            });
    consumers.put(id, loop);
    return id;
  }

  /**
   * Stop a puller created by {@link #pull}.
   *
   * @return true if the puller existed
   */
  public boolean stopPull(String pullerId) {
    return unsubscribe(pullerId);
  }

  // ========== Request/Reply ==========

  /**
   * Send a request and wait for the reply, up to {@code spring.zeromq.request.timeout}.
   *
   * @throws ZeroMQException wrapping a {@link java.util.concurrent.TimeoutException} when the reply
   *     does not arrive in time
   */
  public <T> T request(String endpoint, Object request, Class<T> responseType) {
    return request(endpoint, request, responseType, null);
  }

  /** Synchronous request with CURVE security. See {@link #request(String, Object, Class)}. */
  public <T> T request(
      String endpoint, Object request, Class<T> responseType, ZmqSecurityConfig.CurveConfig curve) {
    try {
      return requestAsync(endpoint, request, responseType, curve).join();
    } catch (CompletionException e) {
      Throwable cause = e.getCause() != null ? e.getCause() : e;
      if (cause instanceof ZeroMQException zmqException) {
        throw zmqException;
      }
      throw new ZeroMQException("Request to " + endpoint + " failed: " + cause.getMessage(), cause);
    }
  }

  /**
   * Send a request without blocking. Any number of requests may be in flight per endpoint; replies
   * are correlated automatically.
   */
  public <T> CompletableFuture<T> requestAsync(
      String endpoint, Object request, Class<T> responseType) {
    return requestAsync(endpoint, request, responseType, null);
  }

  /** Asynchronous request with CURVE security. See {@link #requestAsync(String, Object, Class)}. */
  public <T> CompletableFuture<T> requestAsync(
      String endpoint, Object request, Class<T> responseType, ZmqSecurityConfig.CurveConfig curve) {
    validateEndpoint(endpoint);
    Objects.requireNonNull(request, "Request must not be null");
    Objects.requireNonNull(responseType, "Response type must not be null");
    ensureOpen();

    byte[] payload = toBytes(request);
    RequestChannel channel =
        requestChannels.computeIfAbsent(
            channelKey(endpoint, curve),
            key ->
                new RequestChannel(
                    endpoint,
                    () -> {
                      ZMQ.Socket socket = newConfiguredSocket(ZMQ.DEALER, curve, LOOP_POLL);
                      socket.connect(endpoint);
                      return socket;
                    }));
    messagesSent.increment();
    return channel
        .send(payload, properties.getRequest().getTimeout())
        .thenApply(
            responseBytes -> {
              messagesReceived.increment();
              return fromBytes(responseBytes, responseType);
            });
  }

  /**
   * Start a reply server bound to {@code bindEndpoint}. Handlers run concurrently on a worker pool
   * (virtual threads unless {@code spring.zeromq.reply.worker-threads} is positive).
   */
  public void reply(String bindEndpoint, ReplyServer.Handler handler) {
    reply(bindEndpoint, handler, null);
  }

  /** Reply server with CURVE security. See {@link #reply(String, ReplyServer.Handler)}. */
  public void reply(
      String bindEndpoint, ReplyServer.Handler handler, ZmqSecurityConfig.CurveConfig curve) {
    validateEndpoint(bindEndpoint);
    Objects.requireNonNull(handler, "Handler must not be null");
    ensureOpen();

    ReplyServer server =
        new ReplyServer(
            bindEndpoint,
            () -> {
              ZMQ.Socket socket = newConfiguredSocket(ZMQ.ROUTER, curve, LOOP_POLL);
              socket.bind(bindEndpoint);
              return socket;
            },
            wrapWithMetrics(handler),
            properties.getReply().getWorkerThreads());
    replyServers.add(server);
  }

  private ReplyServer.Handler wrapWithMetrics(ReplyServer.Handler handler) {
    return request -> {
      messagesReceived.increment();
      byte[] response = handler.handle(request);
      messagesSent.increment();
      return response;
    };
  }

  // ========== Lifecycle and internals ==========

  /** Snapshot of cumulative message counts. */
  public Map<String, Long> getOperationStats() {
    return Map.of("messagesSent", messagesSent.sum(), "messagesReceived", messagesReceived.sum());
  }

  /** Stop all channels, consumers and reply servers. Idempotent. */
  public void shutdown() {
    if (closed) {
      return;
    }
    closed = true;
    log.info("component=zeromq-template event=shutdown-start");
    consumers.values().forEach(ReceiveLoop::stop);
    consumers.clear();
    requestChannels.values().forEach(RequestChannel::close);
    requestChannels.clear();
    replyServers.forEach(ReplyServer::close);
    replyServers.clear();
    pushChannels.values().forEach(SendChannel::close);
    pushChannels.clear();
    pubChannels.values().forEach(SendChannel::close);
    pubChannels.clear();
    log.info(
        "component=zeromq-template event=shutdown-complete sent={} received={}",
        messagesSent.sum(),
        messagesReceived.sum());
  }

  @Override
  public void close() {
    shutdown();
  }

  private ZMQ.Socket newConfiguredSocket(
      int type, ZmqSecurityConfig.CurveConfig curve, Duration receiveTimeout) {
    String correlationId = UUID.randomUUID().toString();
    ZMQ.Socket socket =
        curve != null
            ? socketFactory.createSocket(type, curve, correlationId)
            : socketFactory.createSocket(type, correlationId);
    ZeroMqProperties.Socket cfg = properties.getSocket();
    socket.setSndHWM(cfg.getSendHighWaterMark());
    socket.setRcvHWM(cfg.getReceiveHighWaterMark());
    socket.setSendTimeOut((int) cfg.getSendTimeout().toMillis());
    socket.setReceiveTimeOut((int) receiveTimeout.toMillis());
    socket.setLinger((int) cfg.getLinger().toMillis());
    return socket;
  }

  private byte[] toBytes(Object message) {
    return findConverter(message.getClass()).toBytes(message);
  }

  private <T> T fromBytes(byte[] payload, Class<T> type) {
    return findConverter(type).fromBytes(payload, type);
  }

  private MessageConverter findConverter(Class<?> type) {
    MessageConverter cached = converterCache.get(type);
    if (cached != null) {
      return cached;
    }
    MessageConverter found =
        messageConverters.stream()
            .filter(c -> c.supports(type))
            .max(Comparator.comparingInt(MessageConverter::getPriority))
            .orElseThrow(
                () -> new ZeroMQException("No message converter supports type: " + type.getName()));
    converterCache.putIfAbsent(type, found);
    return found;
  }

  private static String channelKey(String endpoint, ZmqSecurityConfig.CurveConfig curve) {
    if (curve == null) {
      return endpoint;
    }
    // Public keys identify the security context; never include secret keys in map keys.
    return endpoint + '|' + curve.getServerPublicKey() + '|' + curve.getClientPublicKey();
  }

  private void ensureOpen() {
    if (closed) {
      throw new ZeroMQException("ZeroMqTemplate has been shut down");
    }
  }

  private static void validateEndpoint(String endpoint) {
    if (endpoint == null || endpoint.isBlank()) {
      throw new IllegalArgumentException("Endpoint must not be null or blank");
    }
  }

  private static void validateTopic(String topic) {
    if (topic == null || topic.isBlank()) {
      throw new IllegalArgumentException("Topic must not be null or blank");
    }
  }
}
