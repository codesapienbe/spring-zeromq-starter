package com.example.zeromq.autoconfig.engine;

import com.example.zeromq.core.exception.ZeroMQException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.zeromq.ZMQ;

/**
 * Asynchronous request client over a single long-lived DEALER socket.
 *
 * <p>Unlike REQ, a DEALER socket pipelines any number of in-flight requests, so one channel serves
 * all caller threads concurrently. Each request carries an 8-byte correlation-id frame; the
 * matching {@link ReplyServer} echoes the id back so replies complete the right future regardless
 * of ordering.
 *
 * <p>The socket is owned exclusively by the channel's event-loop thread. Caller threads only
 * enqueue work and receive a {@link CompletableFuture}; the loop sends pending requests, reads
 * replies and expires requests past their deadline.
 *
 * @author Spring ZeroMQ Team
 * @since 0.2.0
 */
public final class RequestChannel implements AutoCloseable {

  private static final Logger log = LoggerFactory.getLogger(RequestChannel.class);
  private static final long TIMEOUT_SWEEP_INTERVAL_NANOS = 10_000_000L; // 10ms

  private record Outbound(long correlationId, byte[] payload) {}

  private record Pending(CompletableFuture<byte[]> future, long deadlineNanos) {}

  private final String endpoint;
  private final ConcurrentLinkedQueue<Outbound> outbound = new ConcurrentLinkedQueue<>();
  private final ConcurrentHashMap<Long, Pending> pending = new ConcurrentHashMap<>();
  private final AtomicLong correlationCounter = new AtomicLong();
  private final Thread loop;
  private volatile boolean running = true;

  /**
   * Create and start a request channel.
   *
   * @param endpoint the server endpoint (for diagnostics)
   * @param socketSupplier creates, configures and connects the DEALER socket on the loop thread; it
   *     must have a short receive timeout (around 1ms) so the loop alternates between sending and
   *     receiving without stalling either direction
   */
  public RequestChannel(String endpoint, Supplier<ZMQ.Socket> socketSupplier) {
    this.endpoint = endpoint;
    this.loop = new Thread(() -> runLoop(socketSupplier), "zeromq-request-" + endpoint);
    this.loop.setDaemon(true);
    this.loop.start();
  }

  /**
   * Submit a request.
   *
   * @param payload serialized request bytes
   * @param timeout how long to wait for the reply before the future completes exceptionally with
   *     {@link TimeoutException}
   * @return a future holding the raw reply bytes
   */
  public CompletableFuture<byte[]> send(byte[] payload, Duration timeout) {
    if (!running) {
      return CompletableFuture.failedFuture(
          new ZeroMQException("Request channel already closed for " + endpoint));
    }
    long id = correlationCounter.incrementAndGet();
    CompletableFuture<byte[]> future = new CompletableFuture<>();
    pending.put(id, new Pending(future, System.nanoTime() + timeout.toNanos()));
    outbound.add(new Outbound(id, payload));
    return future;
  }

  private void runLoop(Supplier<ZMQ.Socket> socketSupplier) {
    ZMQ.Socket socket = null;
    try {
      socket = socketSupplier.get();
      log.info("component=zeromq-request-channel event=started endpoint={}", endpoint);
      long lastSweep = System.nanoTime();
      while (running) {
        drainOutbound(socket);
        receiveReplies(socket);
        long now = System.nanoTime();
        if (now - lastSweep >= TIMEOUT_SWEEP_INTERVAL_NANOS) {
          lastSweep = now;
          expireTimedOut(now);
        }
      }
    } catch (Exception e) {
      if (running) {
        log.error(
            "component=zeromq-request-channel event=loop-failed endpoint={} error={}",
            endpoint,
            e.getMessage(),
            e);
      }
    } finally {
      failAllPending();
      if (socket != null) {
        try {
          socket.close();
        } catch (Exception ignored) {
          // context shutdown may already have closed it
        }
      }
      log.info("component=zeromq-request-channel event=stopped endpoint={}", endpoint);
    }
  }

  private void drainOutbound(ZMQ.Socket socket) {
    Outbound out;
    while ((out = outbound.poll()) != null) {
      boolean sent =
          socket.sendMore(longToBytes(out.correlationId())) && socket.send(out.payload(), 0);
      if (!sent) {
        Pending p = pending.remove(out.correlationId());
        if (p != null) {
          p.future()
              .completeExceptionally(
                  new ZeroMQException(
                      "Send timed out (back-pressure: high-water-mark reached) on " + endpoint));
        }
      }
    }
  }

  private void receiveReplies(ZMQ.Socket socket) {
    // First recv waits up to the socket's receive timeout (~1ms); subsequent ones drain
    // whatever is already queued without waiting.
    byte[] idFrame = socket.recv();
    while (idFrame != null) {
      byte[] payload = socket.hasReceiveMore() ? socket.recv() : null;
      while (socket.hasReceiveMore()) {
        socket.recv(); // realign on protocol violations
      }
      if (payload != null && idFrame.length == Long.BYTES) {
        Pending p = pending.remove(bytesToLong(idFrame));
        if (p != null) {
          p.future().complete(payload);
        }
      }
      idFrame = socket.recv(ZMQ.DONTWAIT);
    }
  }

  private void expireTimedOut(long now) {
    Iterator<Map.Entry<Long, Pending>> it = pending.entrySet().iterator();
    while (it.hasNext()) {
      Map.Entry<Long, Pending> entry = it.next();
      if (now >= entry.getValue().deadlineNanos()) {
        it.remove();
        entry
            .getValue()
            .future()
            .completeExceptionally(
                new TimeoutException("No reply from " + endpoint + " within timeout"));
      }
    }
  }

  private void failAllPending() {
    pending.forEach(
        (id, p) ->
            p.future()
                .completeExceptionally(
                    new ZeroMQException("Request channel closed for " + endpoint)));
    pending.clear();
  }

  static byte[] longToBytes(long value) {
    return ByteBuffer.allocate(Long.BYTES).putLong(value).array();
  }

  static long bytesToLong(byte[] bytes) {
    return ByteBuffer.wrap(bytes).getLong();
  }

  @Override
  public void close() {
    running = false;
    try {
      loop.join(5_000);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
