package com.i2iacademy.kafka.serde;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.i2iacademy.kafka.model.Order;
import org.apache.kafka.common.serialization.Serializer;

import java.nio.charset.StandardCharsets;

/**
 * Turns an Order object into JSON bytes so Kafka can transport it.
 */
public class OrderSerializer implements Serializer<Order> {

    private final ObjectMapper mapper = new ObjectMapper();

    @Override
    public byte[] serialize(String topic, Order order) {
        try {
            if (order == null) {
                return null;
            }
            return mapper.writeValueAsString(order).getBytes(StandardCharsets.UTF_8);
        } catch (Exception e) {
            throw new RuntimeException("Error serializing Order object", e);
        }
    }
}
