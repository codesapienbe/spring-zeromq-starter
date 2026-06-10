package com.example.zeromq.core;

import com.example.zeromq.core.exception.SerializationException;

/**
 * Pass-through converter for raw {@code byte[]} payloads.
 *
 * <p>This converter performs no copying or transformation and is the fastest path through the
 * messaging layer. High-throughput callers that manage their own serialization should send and
 * receive {@code byte[]} so that no JSON processing happens on the hot path.
 *
 * @author Spring ZeroMQ Team
 * @since 0.2.0
 */
public class ByteArrayMessageConverter implements MessageConverter {

  @Override
  public boolean supports(Class<?> type) {
    return byte[].class.equals(type);
  }

  @Override
  public byte[] toBytes(Object obj) throws SerializationException {
    if (!(obj instanceof byte[] bytes)) {
      throw new SerializationException(
          "ByteArrayMessageConverter only supports byte[], got: " + obj.getClass().getName());
    }
    return bytes;
  }

  @Override
  @SuppressWarnings("unchecked")
  public <T> T fromBytes(byte[] data, Class<T> targetType) throws SerializationException {
    if (!byte[].class.equals(targetType)) {
      throw new SerializationException(
          "ByteArrayMessageConverter only supports byte[], got: " + targetType.getName());
    }
    return (T) data;
  }

  @Override
  public int getPriority() {
    // Higher than JacksonMessageConverter so byte[] always takes the zero-copy path.
    return 100;
  }
}
