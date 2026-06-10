package com.example.zeromq.autoconfig;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Configuration properties for the ZeroMQ messaging engine.
 *
 * <p>All settings bind under the {@code spring.zeromq} prefix. The defaults are sized for
 * high-throughput operation: generous high-water-marks, multiple ZeroMQ I/O threads and a bounded
 * send timeout so producers experience back-pressure instead of unbounded buffering.
 *
 * @author Spring ZeroMQ Team
 * @since 0.1.0
 */
@ConfigurationProperties(prefix = "spring.zeromq")
public class ZeroMqProperties {

  /** Whether ZeroMQ auto-configuration is enabled. */
  private boolean enabled = true;

  /**
   * Number of ZeroMQ I/O threads for the shared context. The ZeroMQ guide's rule of thumb is one
   * I/O thread per gigabyte-per-second of traffic; message-rate-bound workloads benefit from at
   * least two.
   */
  private int ioThreads = Math.max(2, Runtime.getRuntime().availableProcessors() / 2);

  private final Socket socket = new Socket();
  private final Request request = new Request();
  private final Reply reply = new Reply();
  private final Security security = new Security();

  public boolean isEnabled() {
    return enabled;
  }

  public void setEnabled(boolean enabled) {
    this.enabled = enabled;
  }

  public int getIoThreads() {
    return ioThreads;
  }

  public void setIoThreads(int ioThreads) {
    this.ioThreads = ioThreads;
  }

  public Socket getSocket() {
    return socket;
  }

  public Request getRequest() {
    return request;
  }

  public Reply getReply() {
    return reply;
  }

  public Security getSecurity() {
    return security;
  }

  /** Socket-level tuning applied to every channel the template creates. */
  public static class Socket {

    /** Send high-water-mark (outbound buffered messages per socket before back-pressure). */
    private int sendHighWaterMark = 100_000;

    /** Receive high-water-mark (inbound buffered messages per socket). */
    private int receiveHighWaterMark = 100_000;

    /**
     * How long a producer blocks when the send high-water-mark is reached before the operation
     * fails with a back-pressure error. PUB sockets ignore this and drop instead, per ZeroMQ
     * semantics.
     */
    private Duration sendTimeout = Duration.ofSeconds(2);

    /** Receive poll interval for internal receive loops; bounds shutdown responsiveness. */
    private Duration receivePollInterval = Duration.ofMillis(100);

    /** Linger period applied on socket close. */
    private Duration linger = Duration.ofSeconds(1);

    public int getSendHighWaterMark() {
      return sendHighWaterMark;
    }

    public void setSendHighWaterMark(int sendHighWaterMark) {
      this.sendHighWaterMark = sendHighWaterMark;
    }

    public int getReceiveHighWaterMark() {
      return receiveHighWaterMark;
    }

    public void setReceiveHighWaterMark(int receiveHighWaterMark) {
      this.receiveHighWaterMark = receiveHighWaterMark;
    }

    public Duration getSendTimeout() {
      return sendTimeout;
    }

    public void setSendTimeout(Duration sendTimeout) {
      this.sendTimeout = sendTimeout;
    }

    public Duration getReceivePollInterval() {
      return receivePollInterval;
    }

    public void setReceivePollInterval(Duration receivePollInterval) {
      this.receivePollInterval = receivePollInterval;
    }

    public Duration getLinger() {
      return linger;
    }

    public void setLinger(Duration linger) {
      this.linger = linger;
    }
  }

  /** Request/reply client settings. */
  public static class Request {

    /** Default timeout for synchronous and asynchronous requests. */
    private Duration timeout = Duration.ofSeconds(5);

    public Duration getTimeout() {
      return timeout;
    }

    public void setTimeout(Duration timeout) {
      this.timeout = timeout;
    }
  }

  /** Reply-server worker settings. */
  public static class Reply {

    /**
     * Number of platform worker threads handling requests. Zero or negative selects a
     * virtual-thread-per-task executor, which is the recommended default for handlers that block on
     * I/O.
     */
    private int workerThreads = 0;

    public int getWorkerThreads() {
      return workerThreads;
    }

    public void setWorkerThreads(int workerThreads) {
      this.workerThreads = workerThreads;
    }
  }

  /** Transport security settings. */
  public static class Security {

    /** Security mechanism: NONE, PLAIN or CURVE. CURVE is required for the prod profile. */
    private String mechanism = "NONE";

    /** Security profile: dev, test or prod. */
    private String profile = "dev";

    private final Curve curve = new Curve();

    public String getMechanism() {
      return mechanism;
    }

    public void setMechanism(String mechanism) {
      this.mechanism = mechanism;
    }

    public String getProfile() {
      return profile;
    }

    public void setProfile(String profile) {
      this.profile = profile;
    }

    public Curve getCurve() {
      return curve;
    }

    /** CURVE key material in Z85 encoding. Never log these values. */
    public static class Curve {

      private String serverPublicKey;
      private String serverSecretKey;
      private String clientPublicKey;
      private String clientSecretKey;

      public String getServerPublicKey() {
        return serverPublicKey;
      }

      public void setServerPublicKey(String serverPublicKey) {
        this.serverPublicKey = serverPublicKey;
      }

      public String getServerSecretKey() {
        return serverSecretKey;
      }

      public void setServerSecretKey(String serverSecretKey) {
        this.serverSecretKey = serverSecretKey;
      }

      public String getClientPublicKey() {
        return clientPublicKey;
      }

      public void setClientPublicKey(String clientPublicKey) {
        this.clientPublicKey = clientPublicKey;
      }

      public String getClientSecretKey() {
        return clientSecretKey;
      }

      public void setClientSecretKey(String clientSecretKey) {
        this.clientSecretKey = clientSecretKey;
      }
    }
  }
}
