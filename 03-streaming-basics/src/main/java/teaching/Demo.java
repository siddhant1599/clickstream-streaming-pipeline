package teaching;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.StreamingQuery;

final class Demo implements AutoCloseable {
    static final String BROKER = "localhost:9092";
    final SparkSession spark;
    private final KafkaProducer<String, String> producer;
    private final Path work;

    Demo(String lesson) throws Exception {
        work = java.nio.file.Files.createDirectories(Path.of("target", "demo-" + UUID.randomUUID()));
        producer = new KafkaProducer<>(Map.of("bootstrap.servers", BROKER,
                "key.serializer", StringSerializer.class, "value.serializer", StringSerializer.class));
        spark = SparkSession.builder().appName(lesson).master("local[*]")
                .config("spark.sql.shuffle.partitions", 2)
                .config("spark.sql.session.timeZone", "UTC")
                .config("spark.ui.enabled", false)
                .getOrCreate();
        spark.sparkContext().setLogLevel("ERROR");
    }

    String topic(String name) throws Exception {
        return topic(name, 1);
    }

    String topic(String name, int partitions) throws Exception {
        String topic = name + "-" + UUID.randomUUID();
        try (var admin = Admin.create(Map.of("bootstrap.servers", BROKER))) {
            admin.createTopics(List.of(new NewTopic(topic, partitions, (short) 1)))
                    .all().get(15, TimeUnit.SECONDS);
        }
        return topic;
    }

    void send(String topic, String id, String user, String page, String time) throws Exception {
        String json = """
                {"eventId":"%s","userId":"%s","page":"%s","eventTime":"2025-01-01T%sZ"}"""
                .formatted(id, user, page, time);
        producer.send(new ProducerRecord<>(topic, user, json)).get(10, TimeUnit.SECONDS);
    }

    String path(String name) {
        return work.resolve(name).toString();
    }

    static void finish(StreamingQuery query) throws Exception {
        try {
            if (!query.awaitTermination(TimeUnit.MINUTES.toMillis(2))) {
                throw new IllegalStateException("Timed out: " + query.name());
            }
        } finally {
            if (query.isActive()) query.stop();
        }
    }

    static void expect(boolean condition, String message) {
        if (!condition) throw new IllegalStateException(message);
    }

    @Override
    public void close() {
        try {
            spark.stop();
        } finally {
            producer.close();
        }
    }
}
