# Stamping event time at the source

**Level: Basic**

[Back to 02-ingestion-service](../README.md)

```text
accepted click -> UTC timestamp -> eventTime
```

Event time lets a consumer group clicks by when they were observed instead of when a later batch ran. The collector is the source in this example and stamps receipt time with `Instant.now()`; this is not the browser's original interaction time if the request was delayed.

<!-- snippet: 02-ingestion-service/src/main/java/teaching/Main.java#stamping-event-time-at-the-source -->

[Open Main.java on GitHub (lines 104-107)](../src/main/java/teaching/Main.java#L104-L107)

```java
        static ClickEvent stamp(ClickRequest request) {
            return new ClickEvent(UUID.randomUUID().toString(), request.userId(), request.page(),
                    Instant.now().toString());
        }
```

<!-- /snippet -->

## Try it

Run twice and compare `eventTime` values. Find the line where a trusted client timestamp would be used if browser time were required.
