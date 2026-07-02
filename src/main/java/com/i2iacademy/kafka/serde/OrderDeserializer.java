package com.i2iacademy.kafka.serde;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.i2iacademy.kafka.model.Order;
import org.apache.kafka.common.serialization.Deserializer;

/**
 * Turns JSON bytes coming from Kafka back into an Order object.
 */
public class OrderDeserializer implements Deserializer<Order> {

    private final ObjectMapper mapper = new ObjectMapper();

    @Override
    public Order deserialize(String topic, byte[] data) {
        try {
            if (data == null) {
                return null;
            }
            return mapper.readValue(data, Order.class);
        } catch (Exception e) {
            throw new RuntimeException("Error deserializing Order object", e);
        }
    }
}
