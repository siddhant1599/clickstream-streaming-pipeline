# Request validation

**Level: Basic**

[Back to 02-ingestion-service](../README.md)

```text
request -> valid? -> stamp | HTTP 400
```

Bad input is cheaper to reject at the boundary than to clean up downstream. This endpoint requires a nonblank user ID and a page starting with `/`, returning HTTP 400 before creating or publishing an event if either check fails.

<!-- snippet: 02-ingestion-service/src/main/java/teaching/Main.java#request-validation -->

[Open Main.java on GitHub (lines 95-100)](../src/main/java/teaching/Main.java#L95-L100)

```java
        static void validate(ClickRequest request) {
            if (request.userId() == null || request.userId().isBlank()
                    || request.page() == null || !request.page().startsWith("/")) {
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Require userId and a page path");
            }
        }
```

<!-- /snippet -->

## Try it

Change the invalid fixture to a nonblank user ID but a page of `home`. It should still get HTTP 400.
