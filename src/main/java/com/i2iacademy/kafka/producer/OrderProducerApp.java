package com.i2iacademy.kafka.producer;

import com.i2iacademy.kafka.model.Order;
import com.i2iacademy.kafka.serde.OrderSerializer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;

public class OrderProducerApp {

    private static final String TOPIC = "orders-topic";
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";

    public static void main(String[] args) throws Exception {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, OrderSerializer.class.getName());

        try (KafkaProducer<String, Order> producer = new KafkaProducer<>(props)) {

            Order[] orders = new Order[]{
                    new Order("ORD-1001", "Mechanical Keyboard", 1, 79.90),
                    new Order("ORD-1002", "USB-C Hub", 2, 24.50),
                    new Order("ORD-1003", "27\" Monitor", 1, 219.99)
            };

            for (Order order : orders) {
                ProducerRecord<String, Order> record =
                        new ProducerRecord<>(TOPIC, order.getOrderId(), order);

                producer.send(record, (RecordMetadata metadata, Exception exception) -> {
                    if (exception != null) {
                        exception.printStackTrace();
                    } else {
                        System.out.printf("Sent -> topic=%s, partition=%d, offset=%d, order=%s%n",
                                metadata.topic(), metadata.partition(), metadata.offset(), order);
                    }
                });

                Thread.sleep(500); // small delay so the console output is easy to follow
            }

            producer.flush();
            System.out.println("All orders sent.");
        }
    }
}
