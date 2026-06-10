package com.example.zeromq.autoconfig;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.zeromq.core.ByteArrayMessageConverter;
import com.example.zeromq.core.JacksonMessageConverter;
import com.example.zeromq.core.ZmqContextHolder;
import com.example.zeromq.core.ZmqSocketFactory;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

class ZeroMqAutoConfigurationTest {

  private final ApplicationContextRunner runner =
      new ApplicationContextRunner()
          .withConfiguration(AutoConfigurations.of(ZeroMqAutoConfiguration.class));

  @Test
  void registersAllCoreBeans() {
    runner.run(
        context -> {
          assertThat(context).hasSingleBean(ZmqContextHolder.class);
          assertThat(context).hasSingleBean(ZmqSocketFactory.class);
          assertThat(context).hasSingleBean(ZeroMqTemplate.class);
          assertThat(context).hasSingleBean(ByteArrayMessageConverter.class);
          assertThat(context).hasSingleBean(JacksonMessageConverter.class);
        });
  }

  @Test
  void bindsProperties() {
    runner
        .withPropertyValues(
            "spring.zeromq.io-threads=3",
            "spring.zeromq.socket.send-high-water-mark=5000",
            "spring.zeromq.request.timeout=250ms")
        .run(
            context -> {
              ZeroMqProperties properties = context.getBean(ZeroMqProperties.class);
              assertThat(properties.getIoThreads()).isEqualTo(3);
              assertThat(properties.getSocket().getSendHighWaterMark()).isEqualTo(5000);
              assertThat(properties.getRequest().getTimeout().toMillis()).isEqualTo(250);
            });
  }

  @Test
  void canBeDisabled() {
    runner
        .withPropertyValues("spring.zeromq.enabled=false")
        .run(context -> assertThat(context).doesNotHaveBean(ZeroMqTemplate.class));
  }

  @Test
  void prodProfileWithoutCurveFailsFast() {
    runner
        .withPropertyValues(
            "spring.zeromq.security.profile=prod", "spring.zeromq.security.mechanism=NONE")
        .run(
            context -> {
              assertThat(context).hasFailed();
              assertThat(context.getStartupFailure())
                  .rootCause()
                  .hasMessageContaining("requires spring.zeromq.security.mechanism=CURVE");
            });
  }

  @Test
  void prodProfileWithCurveStarts() {
    runner
        .withPropertyValues(
            "spring.zeromq.security.profile=prod", "spring.zeromq.security.mechanism=CURVE")
        .run(context -> assertThat(context).hasSingleBean(ZeroMqTemplate.class));
  }
}
