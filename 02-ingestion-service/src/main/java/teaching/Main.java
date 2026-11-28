package teaching;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.web.servlet.context.ServletWebServerApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@SpringBootApplication
public class Main {
    private static final String BROKER = "localhost:9092";
    private static final String TOPIC = "collect-" + UUID.randomUUID();

    public static void main(String[] args) throws Exception {
        try (var admin = Admin.create(Map.of("bootstrap.servers", BROKER))) {
            admin.createTopics(List.of(new NewTopic(TOPIC, 1, (short) 1)))
                    .all().get(10, TimeUnit.SECONDS);
        }
        try (var context = (ServletWebServerApplicationContext) SpringApplication.run(Main.class,
                "--server.address=127.0.0.1", "--server.port=0", "--spring.main.banner-mode=off")) {
            URI uri = URI.create("http://127.0.0.1:" + context.getWebServer().getPort() + "/collect");
            var client = HttpClient.newHttpClient();
            var invalid = post(client, uri, """
                    {"userId":"","page":"/home"}""");
            var valid = post(client, uri, """
                    {"userId":"ana","page":"/home"}""");
            if (invalid.statusCode() != 400 || valid.statusCode() != 202) {
                throw new IllegalStateException("Unexpected response: " + invalid + ", " + valid);
            }
            System.out.println("Invalid click: HTTP " + invalid.statusCode());
            System.out.println("Valid click: HTTP " + valid.statusCode() + " " + valid.body());
        }
    }

    static HttpResponse<String> post(HttpClient client, URI uri, String body) throws Exception {
        var request = HttpRequest.newBuilder(uri).header("Content-Type", "application/json")
                .timeout(java.time.Duration.ofSeconds(15)).POST(HttpRequest.BodyPublishers.ofString(body)).build();
        return client.send(request, HttpResponse.BodyHandlers.ofString());
    }

    @Bean
    KafkaProducer<String, String> producer() {
        return new KafkaProducer<>(Map.of(
                "bootstrap.servers", BROKER,
                "key.serializer", "org.apache.kafka.common.serialization.StringSerializer",
                "value.serializer", "org.apache.kafka.common.serialization.StringSerializer",
                "acks", "all"));
    }

    record ClickRequest(String userId, String page) {}
    record ClickEvent(String eventId, String userId, String page, String eventTime) {}

    @RestController
    static class Collector {
        private final KafkaProducer<String, String> producer;
        private final ObjectMapper mapper;

        Collector(KafkaProducer<String, String> producer, ObjectMapper mapper) {
            this.producer = producer;
            this.mapper = mapper;
        }

        // region collect-endpoint
        @PostMapping("/collect")
        @ResponseStatus(HttpStatus.ACCEPTED)
        ClickEvent collect(@RequestBody ClickRequest request) {
            validate(request);
            ClickEvent event = stamp(request);
            publish(event);
            return event;
        }
        // endregion

        // region request-validation
        static void validate(ClickRequest request) {
            if (request.userId() == null || request.userId().isBlank()
                    || request.page() == null || !request.page().startsWith("/")) {
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Require userId and a page path");
            }
        }
        // endregion

        // region stamping-event-time-at-the-source
        static ClickEvent stamp(ClickRequest request) {
            return new ClickEvent(UUID.randomUUID().toString(), request.userId(), request.page(),
                    Instant.now().toString());
        }
        // endregion

        // region publishing-to-kafka
        void publish(ClickEvent event) {
            try {
                String value = mapper.writeValueAsString(event);
                var sent = producer.send(new ProducerRecord<>(TOPIC, event.userId(), value))
                        .get(5, TimeUnit.SECONDS);
                System.out.printf("Published click: partition=%d offset=%d%n", sent.partition(), sent.offset());
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
                throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Kafka send interrupted", failure);
            } catch (JsonProcessingException failure) {
                throw new ResponseStatusException(HttpStatus.INTERNAL_SERVER_ERROR, "Cannot encode click", failure);
            } catch (Exception failure) {
                throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Kafka send not confirmed", failure);
            }
        }
        // endregion
    }
}
