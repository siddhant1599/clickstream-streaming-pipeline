# The click event schema

**Level: Basic**

[Back to 01-kafka-basics](../README.md)

```text
eventId + userId + page + eventTime -> Kafka value
```

A shared event shape lets consumers interpret the producer's bytes. This demo encodes fixed sample values as JSON: `eventId` identifies a click, `userId` identifies the actor, `page` is the path, and `eventTime` is its UTC timestamp. For arbitrary input use a JSON serializer, as in project 02.

<!-- snippet: 01-kafka-basics/src/main/java/teaching/Main.java#click-event-schema -->

[Open Main.java on GitHub (lines 58-64)](../src/main/java/teaching/Main.java#L58-L64)

```java
    record ClickEvent(String eventId, String userId, String page, String eventTime) {
        String json() {
            return """
                    {"eventId":"%s","userId":"%s","page":"%s","eventTime":"%s"}"""
                    .formatted(eventId, userId, page, eventTime);
        }
    }
```

<!-- /snippet -->

## Try it

Change the first fixture's page to `/about`, rerun, and find the changed field in the consumed JSON.
