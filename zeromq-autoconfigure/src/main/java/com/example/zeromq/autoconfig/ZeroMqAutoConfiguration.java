package com.example.zeromq.autoconfig;

import com.example.zeromq.core.ByteArrayMessageConverter;
import com.example.zeromq.core.JacksonMessageConverter;
import com.example.zeromq.core.MessageConverter;
import com.example.zeromq.core.ZmqContextHolder;
import com.example.zeromq.core.ZmqSecurityConfig;
import com.example.zeromq.core.ZmqSocketFactory;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

/**
 * Auto-configuration for ZeroMQ Spring Boot integration.
 *
 * <p>Activates when JeroMQ is on the classpath; disable with {@code spring.zeromq.enabled=false}.
 * Enforces the security policy: the {@code prod} security profile requires the CURVE mechanism and
 * the application fails fast at startup otherwise.
 *
 * @author Spring ZeroMQ Team
 * @since 0.1.0
 */
@AutoConfiguration
@ConditionalOnClass({ZmqContextHolder.class, org.zeromq.ZMQ.class})
@ConditionalOnProperty(
    prefix = "spring.zeromq",
    name = "enabled",
    havingValue = "true",
    matchIfMissing = true)
@EnableConfigurationProperties(ZeroMqProperties.class)
public class ZeroMqAutoConfiguration {

  private static final Logger log = LoggerFactory.getLogger(ZeroMqAutoConfiguration.class);

  /**
   * The shared ZeroMQ context, sized from {@code spring.zeromq.io-threads}.
   *
   * @param properties engine configuration
   * @return the context holder bean
   */
  @Bean
  @ConditionalOnMissingBean
  public ZmqContextHolder zmqContextHolder(ZeroMqProperties properties) {
    enforceSecurityPolicy(properties);
    log.info("Creating ZeroMQ context holder with {} I/O threads", properties.getIoThreads());
    return new ZmqContextHolder(properties.getIoThreads());
  }

  /**
   * Security policy holder applying NONE/PLAIN/CURVE configuration to sockets.
   *
   * @return the security config bean
   */
  @Bean
  @ConditionalOnMissingBean
  public ZmqSecurityConfig zmqSecurityConfig() {
    return new ZmqSecurityConfig();
  }

  /**
   * Socket factory creating security-configured sockets from the shared context.
   *
   * @param contextHolder the context holder
   * @param securityConfig the security configuration
   * @param meterRegistry optional metrics registry
   * @return the socket factory bean
   */
  @Bean
  @ConditionalOnMissingBean
  public ZmqSocketFactory zmqSocketFactory(
      ZmqContextHolder contextHolder,
      ZmqSecurityConfig securityConfig,
      ObjectProvider<MeterRegistry> meterRegistry) {
    return new ZmqSocketFactory(contextHolder, securityConfig, meterRegistry.getIfAvailable());
  }

  /**
   * Zero-copy converter for raw {@code byte[]} payloads (the high-throughput path).
   *
   * @return the byte-array converter bean
   */
  @Bean
  @ConditionalOnMissingBean
  public ByteArrayMessageConverter byteArrayMessageConverter() {
    return new ByteArrayMessageConverter();
  }

  /**
   * JSON converter for arbitrary POJOs.
   *
   * @return the Jackson converter bean
   */
  @Bean
  @ConditionalOnMissingBean
  public JacksonMessageConverter jacksonMessageConverter() {
    return new JacksonMessageConverter();
  }

  /**
   * The central messaging template.
   *
   * @param socketFactory the socket factory
   * @param converters all registered message converters
   * @param properties engine configuration
   * @param meterRegistry optional metrics registry
   * @return the template bean; Spring calls {@code close()} on context shutdown
   */
  @Bean(destroyMethod = "close")
  @ConditionalOnMissingBean
  public ZeroMqTemplate zeroMqTemplate(
      ZmqSocketFactory socketFactory,
      List<MessageConverter> converters,
      ZeroMqProperties properties,
      ObjectProvider<MeterRegistry> meterRegistry) {
    return new ZeroMqTemplate(
        socketFactory, converters, properties, meterRegistry.getIfAvailable());
  }

  private static void enforceSecurityPolicy(ZeroMqProperties properties) {
    String profile = properties.getSecurity().getProfile();
    String mechanism = properties.getSecurity().getMechanism();
    if ("prod".equalsIgnoreCase(profile) && !"CURVE".equalsIgnoreCase(mechanism)) {
      throw new IllegalStateException(
          "spring.zeromq.security.profile=prod requires spring.zeromq.security.mechanism=CURVE "
              + "(found: "
              + mechanism
              + "). PLAIN/NONE are allowed only for dev and test profiles.");
    }
  }
}
