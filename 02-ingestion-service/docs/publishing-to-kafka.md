# Publishing to Kafka

**Level: Basic**

[Back to 02-ingestion-service](../README.md)

```text
click -> JSON + user key -> Kafka -> acknowledgment
```

The endpoint must hand the event to the broker before reporting success. The plain Kafka producer sends a JSON value keyed by the user and waits for metadata or an error; a timeout does not prove the broker failed to write the event.

<!-- snippet: 02-ingestion-service/src/main/java/teaching/Main.java#publishing-to-kafka -->

[Open Main.java on GitHub (lines 111-125)](../src/main/java/teaching/Main.java#L111-L125)

```java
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
```

<!-- /snippet -->

## Try it

Find the partition and offset in the service log. Compare it with the HTTP response: which one tells you where Kafka stored the click?
