package com.example.zeromq.autoconfig.engine;

import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.zeromq.ZMQ;

/**
 * A dedicated consumer thread that owns one inbound socket (SUB or PULL) for its whole life.
 *
 * <p>The socket is created, used and closed on the loop thread, satisfying ZeroMQ's
 * single-owner-thread rule without any locking on the hot receive path. The socket must be
 * configured with a finite receive timeout so the loop notices {@link #stop()} promptly.
 *
 * @author Spring ZeroMQ Team
 * @since 0.2.0
 */
public final class ReceiveLoop {

  private static final Logger log = LoggerFactory.getLogger(ReceiveLoop.class);

  /** Receives each inbound message; {@code topic} is null for single-frame (PULL) messages. */
  @FunctionalInterface
  public interface MessageSink {
    void onMessage(byte[] topic, byte[] payload);
  }

  private final Thread thread;
  private volatile boolean running = true;

  /**
   * Create and start a receive loop.
   *
   * @param name thread name (shows up in dumps and logs)
   * @param socketSupplier creates, configures and connects the socket; invoked on the loop thread
   *     so the socket never crosses threads
   * @param expectTopicFrame true for SUB sockets whose messages carry a leading topic frame
   * @param sink receives every message; exceptions thrown by the sink are logged and counted but do
   *     not stop the loop
   */
  public ReceiveLoop(
      String name,
      Supplier<ZMQ.Socket> socketSupplier,
      boolean expectTopicFrame,
      MessageSink sink) {
    this.thread =
        new Thread(
            () -> {
              ZMQ.Socket socket = null;
              try {
                socket = socketSupplier.get();
                log.info("component=zeromq-receive-loop event=started name={}", name);
                while (running) {
                  byte[] first = socket.recv();
                  if (first == null) {
                    continue; // receive timeout: re-check running flag
                  }
                  byte[] topic = null;
                  byte[] payload = first;
                  if (expectTopicFrame && socket.hasReceiveMore()) {
                    topic = first;
                    payload = socket.recv();
                  }
                  // Drain any unexpected extra frames so the stream stays aligned
                  while (socket.hasReceiveMore()) {
                    socket.recv();
                  }
                  if (payload == null) {
                    continue;
                  }
                  try {
                    sink.onMessage(topic, payload);
                  } catch (Exception e) {
                    log.error(
                        "component=zeromq-receive-loop event=handler-error name={} error={}",
                        name,
                        e.getMessage(),
                        e);
                  }
                }
              } catch (Exception e) {
                if (running) {
                  log.error(
                      "component=zeromq-receive-loop event=loop-failed name={} error={}",
                      name,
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
                log.info("component=zeromq-receive-loop event=stopped name={}", name);
              }
            },
            name);
    this.thread.setDaemon(true);
    this.thread.start();
  }

  /** Signal the loop to stop and wait briefly for the thread to exit. */
  public void stop() {
    running = false;
    try {
      thread.join(5_000);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
