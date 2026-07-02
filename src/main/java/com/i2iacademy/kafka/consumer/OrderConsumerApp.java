package com.i2iacademy.kafka.consumer;

import com.i2iacademy.kafka.model.Order;
import com.i2iacademy.kafka.serde.OrderDeserializer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

public class OrderConsumerApp {

    private static final String TOPIC = "orders-topic";
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String GROUP_ID = "orders-consumer-group";

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP_ID);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, OrderDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        try (KafkaConsumer<String, Order> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList(TOPIC));

            System.out.println("Consumer started, waiting for messages... (Ctrl+C to stop)");

            while (true) {
                ConsumerRecords<String, Order> records = consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, Order> record : records) {
                    System.out.printf("Received -> partition=%d, offset=%d, key=%s, order=%s%n",
                            record.partition(), record.offset(), record.key(), record.value());
                }
            }
        }
    }
}
