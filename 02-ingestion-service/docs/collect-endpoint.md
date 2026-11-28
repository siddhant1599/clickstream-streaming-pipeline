# A collect endpoint

**Level: Basic**

[Back to 02-ingestion-service](../README.md)

```text
POST /collect -> validate -> stamp -> publish -> 202
```

A collect endpoint gives a browser or application a simple way to submit a click without connecting to Kafka. Spring maps `POST /collect` to a request body and returns `202` after the demo finishes publishing; the stream has not necessarily processed it yet.

<!-- snippet: 02-ingestion-service/src/main/java/teaching/Main.java#collect-endpoint -->

[Open Main.java on GitHub (lines 84-91)](../src/main/java/teaching/Main.java#L84-L91)

```java
        @PostMapping("/collect")
        @ResponseStatus(HttpStatus.ACCEPTED)
        ClickEvent collect(@RequestBody ClickRequest request) {
            validate(request);
            ClickEvent event = stamp(request);
            publish(event);
            return event;
        }
```

<!-- /snippet -->

## Try it

Run the project and compare the accepted response body with the valid JSON in the HTTP driver.
