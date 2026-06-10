package com.example.zeromq.core;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.example.zeromq.core.exception.SerializationException;
import java.util.Map;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

class MessageConverterTest {

  record Order(String id, int quantity) {}

  @Nested
  class JacksonConverter {

    private final JacksonMessageConverter converter = new JacksonMessageConverter();

    @Test
    void roundTripsPojo() {
      Order order = new Order("o-1", 5);

      byte[] bytes = converter.toBytes(order);
      Order back = converter.fromBytes(bytes, Order.class);

      assertThat(back).isEqualTo(order);
    }

    @Test
    void roundTripsString() {
      byte[] bytes = converter.toBytes("hello");
      assertThat(converter.fromBytes(bytes, String.class)).isEqualTo("hello");
    }

    @Test
    void roundTripsMap() {
      byte[] bytes = converter.toBytes(Map.of("k", "v"));
      assertThat(converter.fromBytes(bytes, Map.class)).containsEntry("k", "v");
    }

    @Test
    void doesNotClaimByteArrays() {
      assertThat(converter.supports(byte[].class)).isFalse();
    }

    @Test
    void rejectsNull() {
      assertThatThrownBy(() -> converter.toBytes(null)).isInstanceOf(SerializationException.class);
    }
  }

  @Nested
  class ByteArrayConverter {

    private final ByteArrayMessageConverter converter = new ByteArrayMessageConverter();

    @Test
    void supportsOnlyByteArrays() {
      assertThat(converter.supports(byte[].class)).isTrue();
      assertThat(converter.supports(String.class)).isFalse();
    }

    @Test
    void passesBytesThroughWithoutCopy() {
      byte[] payload = {1, 2, 3};

      assertThat(converter.toBytes(payload)).isSameAs(payload);
      assertThat(converter.fromBytes(payload, byte[].class)).isSameAs(payload);
    }

    @Test
    void outranksJacksonForByteArrays() {
      assertThat(converter.getPriority())
          .isGreaterThan(new JacksonMessageConverter().getPriority());
    }

    @Test
    void rejectsForeignTypes() {
      assertThatThrownBy(() -> converter.toBytes("text"))
          .isInstanceOf(SerializationException.class);
      assertThatThrownBy(() -> converter.fromBytes(new byte[0], String.class))
          .isInstanceOf(SerializationException.class);
    }
  }

  @Nested
  class CurveKeys {

    @Test
    void generatesValidZ85KeyPairs() {
      ZAuthKeyGenerator.CurveKeyPair pair = ZAuthKeyGenerator.generateKeyPair();

      assertThat(pair.isValid()).isTrue();
      assertThat(ZAuthKeyGenerator.isValidZ85Key(pair.getPublicKey())).isTrue();
      assertThat(ZAuthKeyGenerator.isValidZ85Key(pair.getSecretKey())).isTrue();
    }

    @Test
    void publicKeyDerivationIsExplicitlyUnsupported() {
      // JeroMQ cannot derive a CURVE public key from a secret key; the API documents this
      // by throwing rather than returning a wrong or null value.
      ZAuthKeyGenerator.CurveKeyPair pair = ZAuthKeyGenerator.generateKeyPair();

      assertThatThrownBy(() -> ZAuthKeyGenerator.computePublicKey(pair.getSecretKey()))
          .isInstanceOf(com.example.zeromq.core.exception.SecurityException.class);
    }
  }
}
