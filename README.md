# i2i-Academy-EDAWithApacheKafka-1

Small Event-Driven Architecture exercise using Apache Kafka.

A Kafka broker runs in Docker (KRaft mode, no Zookeeper). A Java **Producer**
publishes custom `Order` objects (serialized as JSON) to the `orders-topic`
topic, and a Java **Consumer** reads them back and prints them to the console.

## Stack
- Apache Kafka 3.7 (official `apache/kafka` Docker image, multi-arch — works on Apple Silicon)
- Java 17, Maven
- Kafka Clients + Jackson (for JSON serialization of the custom object)

## Run locally

1. Start the broker:
   ```bash
   docker compose up -d
   ```
2. Build the project:
   ```bash
   mvn clean compile
   ```
3. In one terminal, start the consumer (it waits for messages):
   ```bash
   mvn exec:java -Dexec.mainClass="com.i2iacademy.kafka.consumer.OrderConsumerApp"
   ```
4. In another terminal, run the producer:
   ```bash
   mvn exec:java -Dexec.mainClass="com.i2iacademy.kafka.producer.OrderProducerApp"
   ```
5. Watch the `Order` objects arrive in the consumer's terminal.

## Cloud deployment

The same `docker-compose.yml` and jar can be deployed to a cloud VM; only
`localhost:9092` needs to be replaced with the VM's address (and the
`KAFKA_ADVERTISED_LISTENERS` value updated accordingly).
