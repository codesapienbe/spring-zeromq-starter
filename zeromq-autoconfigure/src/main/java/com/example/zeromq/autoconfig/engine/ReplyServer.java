package com.example.zeromq.autoconfig.engine;

import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.zeromq.ZMQ;

/**
 * Concurrent reply server over a single long-lived ROUTER socket.
 *
 * <p>Unlike REP — which is lock-step and handles exactly one request at a time — a ROUTER socket
 * accepts any number of concurrent requests. The event-loop thread owns the socket and does nothing
 * but frame I/O; request handling runs on a worker executor (virtual threads by default) so slow
 * handlers never stall the socket.
 *
 * <p>Wire protocol (paired with {@link RequestChannel}): inbound frames are {@code
 * [identity][correlationId][payload]}, replies mirror them.
 *
 * @author Spring ZeroMQ Team
 * @since 0.2.0
 */
public final class ReplyServer implements AutoCloseable {

  private static final Logger log = LoggerFactory.getLogger(ReplyServer.class);

  /** Handles one request's payload bytes and returns the reply payload bytes. */
  @FunctionalInterface
  public interface Handler {
    byte[] handle(byte[] request) throws Exception;
  }

  private record Reply(byte[] identity, byte[] correlationId, byte[] payload) {}

  private final String endpoint;
  private final ConcurrentLinkedQueue<Reply> outbound = new ConcurrentLinkedQueue<>();
  private final ExecutorService workers;
  private final Thread loop;
  private volatile boolean running = true;

  /**
   * Create and start a reply server.
   *
   * @param endpoint the bind endpoint (for diagnostics)
   * @param socketSupplier creates, configures and binds the ROUTER socket on the loop thread; it
   *     must have a short receive timeout (around 1ms)
   * @param handler invoked once per request on a worker thread; a thrown exception produces an
   *     empty reply so the client times out on content rather than transport
   * @param workerThreads platform worker count, or zero/negative for virtual threads
   */
  public ReplyServer(
      String endpoint, Supplier<ZMQ.Socket> socketSupplier, Handler handler, int workerThreads) {
    this.endpoint = endpoint;
    this.workers =
        workerThreads > 0
            ? Executors.newFixedThreadPool(workerThreads)
            : Executors.newVirtualThreadPerTaskExecutor();
    this.loop = new Thread(() -> runLoop(socketSupplier, handler), "zeromq-reply-" + endpoint);
    this.loop.setDaemon(true);
    this.loop.start();
  }

  private void runLoop(Supplier<ZMQ.Socket> socketSupplier, Handler handler) {
    ZMQ.Socket socket = null;
    try {
      socket = socketSupplier.get();
      log.info("component=zeromq-reply-server event=started endpoint={}", endpoint);
      while (running) {
        receiveRequests(socket, handler);
        drainOutbound(socket);
      }
    } catch (Exception e) {
      if (running) {
        log.error(
            "component=zeromq-reply-server event=loop-failed endpoint={} error={}",
            endpoint,
            e.getMessage(),
            e);
      }
    } finally {
      if (socket != null) {
        try {
          socket.close();
        } catch (Exception ignored) {
          // context shutdown may already have closed it
        }
      }
      workers.shutdown();
      try {
        if (!workers.awaitTermination(5, TimeUnit.SECONDS)) {
          workers.shutdownNow();
        }
      } catch (InterruptedException e) {
        workers.shutdownNow();
        Thread.currentThread().interrupt();
      }
      log.info("component=zeromq-reply-server event=stopped endpoint={}", endpoint);
    }
  }

  private void receiveRequests(ZMQ.Socket socket, Handler handler) {
    // First recv waits up to the socket's receive timeout (~1ms); subsequent ones drain
    // whatever is queued without waiting so a burst is dispatched in one pass.
    byte[] identity = socket.recv();
    while (identity != null) {
      byte[] correlationId = socket.hasReceiveMore() ? socket.recv() : null;
      byte[] payload = socket.hasReceiveMore() ? socket.recv() : null;
      while (socket.hasReceiveMore()) {
        socket.recv(); // realign on protocol violations
      }
      if (correlationId != null && payload != null) {
        dispatch(handler, identity, correlationId, payload);
      }
      identity = socket.recv(ZMQ.DONTWAIT);
    }
  }

  private void dispatch(Handler handler, byte[] identity, byte[] correlationId, byte[] payload) {
    workers.execute(
        () -> {
          byte[] response;
          try {
            response = handler.handle(payload);
          } catch (Exception e) {
            log.error(
                "component=zeromq-reply-server event=handler-error endpoint={} error={}",
                endpoint,
                e.getMessage(),
                e);
            response = null;
          }
          outbound.add(
              new Reply(identity, correlationId, response != null ? response : new byte[0]));
        });
  }

  private void drainOutbound(ZMQ.Socket socket) {
    Reply reply;
    while ((reply = outbound.poll()) != null) {
      socket.sendMore(reply.identity());
      socket.sendMore(reply.correlationId());
      socket.send(reply.payload(), 0);
    }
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
