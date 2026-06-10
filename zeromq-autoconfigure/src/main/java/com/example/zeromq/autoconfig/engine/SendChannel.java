package com.example.zeromq.autoconfig.engine;

import com.example.zeromq.core.exception.ZeroMQException;
import org.zeromq.ZMQ;

/**
 * A long-lived outbound socket shared by all producer threads for one endpoint.
 *
 * <p>ZeroMQ sockets are not thread-safe, so every send is guarded by the channel monitor. The
 * socket itself provides the outbound queue: when the send high-water-mark is reached the send
 * blocks for the configured send timeout and then fails, surfacing back-pressure to the caller
 * instead of buffering without bound.
 *
 * <p>Used for PUSH (connect) and PUB (bind) sockets. Note that PUB sockets never block on the
 * high-water-mark; ZeroMQ drops messages for slow subscribers by design.
 *
 * @author Spring ZeroMQ Team
 * @since 0.2.0
 */
public final class SendChannel implements AutoCloseable {

  private final ZMQ.Socket socket;
  private final String endpoint;
  private volatile boolean closed;

  /**
   * Wrap an already configured and connected/bound socket.
   *
   * @param socket the socket to own; the channel takes responsibility for closing it
   * @param endpoint the endpoint the socket is attached to (for diagnostics)
   */
  public SendChannel(ZMQ.Socket socket, String endpoint) {
    this.socket = socket;
    this.endpoint = endpoint;
  }

  /**
   * Send a single-frame message.
   *
   * @param payload the bytes to send
   * @throws ZeroMQException if the channel is closed or back-pressure persists past the send
   *     timeout
   */
  public void send(byte[] payload) {
    synchronized (this) {
      ensureOpen();
      if (!socket.send(payload, 0)) {
        throw new ZeroMQException(
            "Send timed out (back-pressure: high-water-mark reached) on " + endpoint);
      }
    }
  }

  /**
   * Send a two-frame message (topic frame followed by payload frame) atomically.
   *
   * @param topic the topic frame
   * @param payload the payload frame
   * @throws ZeroMQException if the channel is closed or back-pressure persists past the send
   *     timeout
   */
  public void send(byte[] topic, byte[] payload) {
    synchronized (this) {
      ensureOpen();
      if (!socket.sendMore(topic) || !socket.send(payload, 0)) {
        throw new ZeroMQException(
            "Send timed out (back-pressure: high-water-mark reached) on " + endpoint);
      }
    }
  }

  private void ensureOpen() {
    if (closed) {
      throw new ZeroMQException("Send channel already closed for " + endpoint);
    }
  }

  @Override
  public void close() {
    synchronized (this) {
      if (!closed) {
        closed = true;
        socket.close();
      }
    }
  }
}
