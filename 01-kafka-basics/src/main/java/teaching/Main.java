package teaching;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;

public class Main {
    private static final String BROKER = "localhost:9092";

    public static void main(String[] args) throws Exception {
        String topic = "basics-" + UUID.randomUUID();
        createTopic(topic);
        var first = new ClickEvent("c1", "ana", "/home", "2025-01-01T10:00:00Z");
        var second = new ClickEvent("c2", "ana", "/cart", "2025-01-01T10:00:01Z");
        try (var producer = producer()) {
            var a = producer.send(keyByUser(topic, first)).get(10, TimeUnit.SECONDS);
            var b = producer.send(keyByUser(topic, second)).get(10, TimeUnit.SECONDS);
            if (a.partition() != b.partition() || b.offset() != a.offset() + 1) {
                throw new IllegalStateException("Same-user records should be adjacent in one partition");
            }
            String group = "readers-" + UUID.randomUUID();
            var consumed = readOneAndCommit(topic, group);
            var resumed = readOneAndCommit(topic, group);
            var replayed = readOneAndCommit(topic, group + "-new");
            if (consumed.offset() != a.offset() || resumed.offset() != b.offset()
                    || replayed.offset() != a.offset()) {
                throw new IllegalStateException("Consumer group did not resume/replay as expected");
            }
            System.out.printf("Same user: partition=%d, offsets=%d,%d%n", a.partition(), a.offset(), b.offset());
            System.out.printf("Same group resumed at %d; new group replayed offset %d%n",
                    resumed.offset(), replayed.offset());
            System.out.println("Click event: " + consumed.value());
        }
    }

    // region topics-and-partitions
    static void createTopic(String topic) throws Exception {
        try (var admin = Admin.create(Map.of("bootstrap.servers", BROKER))) {
            admin.createTopics(List.of(new NewTopic(topic, 3, (short) 1)))
                    .all().get(10, TimeUnit.SECONDS);
            var description = admin.describeTopics(List.of(topic)).allTopicNames().get().get(topic);
            System.out.println("Topic partitions: " + description.partitions().size());
        }
    }
    // endregion

    // region click-event-schema
    record ClickEvent(String eventId, String userId, String page, String eventTime) {
        String json() {
            return """
                    {"eventId":"%s","userId":"%s","page":"%s","eventTime":"%s"}"""
                    .formatted(eventId, userId, page, eventTime);
        }
    }
    // endregion

    // region keying-by-user-id
    static ProducerRecord<String, String> keyByUser(String topic, ClickEvent event) {
        return new ProducerRecord<>(topic, event.userId(), event.json());
    }
    // endregion

    // region producer-acks-and-idempotence
    static KafkaProducer<String, String> producer() {
        return new KafkaProducer<>(Map.of(
                "bootstrap.servers", BROKER,
                "key.serializer", "org.apache.kafka.common.serialization.StringSerializer",
                "value.serializer", "org.apache.kafka.common.serialization.StringSerializer",
                "acks", "all",
                "enable.idempotence", true,
                "delivery.timeout.ms", 10000,
                "request.timeout.ms", 5000));
    }
    // endregion

    static KafkaConsumer<String, String> consumer(String group) {
        var properties = new Properties();
        properties.putAll(Map.of(
                "bootstrap.servers", BROKER, "group.id", group, "auto.offset.reset", "earliest",
                "enable.auto.commit", "false", "max.poll.records", "1",
                "key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer",
                "value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer"));
        return new KafkaConsumer<>(properties);
    }

    // region consumer-groups-with-offsets
    static ConsumerRecord<String, String> readOneAndCommit(String topic, String group) {
        try (var consumer = consumer(group)) {
            consumer.subscribe(List.of(topic));
            long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
            while (System.nanoTime() < deadline) {
                for (var record : consumer.poll(Duration.ofMillis(250))) {
                    var partition = new TopicPartition(record.topic(), record.partition());
                    consumer.commitSync(Map.of(partition,
                            new org.apache.kafka.clients.consumer.OffsetAndMetadata(record.offset() + 1)));
                    return record;
                }
            }
            throw new IllegalStateException("No record found for " + group);
        }
    }
    // endregion
}
