# 02 · Ingestion Service

**Level: Basic**

Run from this project directory:

```sh
./run.sh
```

The command starts the root Kafka broker if needed, builds this project with its Maven wrapper, runs its fixture and exits. It does not run any other project. To stop the broker afterward, follow the [root cleanup instructions](../README.md#run-one-project).

## Expected output

```text
Published click: partition=0 offset=0
Invalid click: HTTP 400
Valid click: HTTP 202 <event JSON>
```

## Concepts

- [A collect endpoint](docs/collect-endpoint.md)
- [Request validation](docs/request-validation.md)
- [Stamping event time at the source](docs/stamping-event-time-at-the-source.md)
- [Publishing to Kafka](docs/publishing-to-kafka.md)
