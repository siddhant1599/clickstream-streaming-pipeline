# Clickstream Structured Streaming

Seven standalone Java projects teach how to collect click events in Kafka and process them with Spark Structured Streaming. Start with project 01 if Kafka is new to you, or jump to a concept below. Each project creates and seeds its own topic; you do not need the HTTP service or any earlier project running.

## Prerequisites

- JDK 17 on your path, a POSIX shell, and Docker Engine or Desktop with Docker Compose v2 or later.
- Internet access for the Kafka image, Maven Wrapper and Maven dependencies on the first run. The wrapper uses standard shell tools such as `curl` or `wget` and `unzip`. No global Maven or Spark installation is required.
- An available local port `9092`. The teaching broker listens on the loopback address only.
- Python 3.10+ for the documentation maintenance commands.

Projects 03–07 use Spark 3.5 in local mode. Projects use the plain Kafka client for broker calls; only project 02 uses Spring Boot to host a real HTTP endpoint.

## Run one project

From the repo root, for example:

```sh
(cd 03-streaming-basics && ./run.sh)
```

Each project command starts the root Compose service if it is not already available, builds and runs the example, and exits. The project README lists the expected output. Spark checkpoints and output files go under that project's ignored `target/` directory. To stop Kafka and delete the disposable Kafka volume, run this from the repo root:

```sh
docker compose down -v
```

## Run all projects

```sh
./run-all.sh
```

This starts Kafka, runs projects 01–07 in order, and removes the Kafka container and its teaching volume when the script exits, including after a failure. Running it deletes the local broker's teaching data.

## Concept index

| Concept | Project | Doc |
| --- | --- | --- |
| Topics and partitions | [01-kafka-basics](01-kafka-basics/README.md) | [Concept doc](01-kafka-basics/docs/topics-and-partitions.md) |
| The click event schema | [01-kafka-basics](01-kafka-basics/README.md) | [Concept doc](01-kafka-basics/docs/click-event-schema.md) |
| Keying by user ID | [01-kafka-basics](01-kafka-basics/README.md) | [Concept doc](01-kafka-basics/docs/keying-by-user-id.md) |
| Producer acknowledgments and idempotence | [01-kafka-basics](01-kafka-basics/README.md) | [Concept doc](01-kafka-basics/docs/producer-acks-and-idempotence.md) |
| Consumer groups with offsets | [01-kafka-basics](01-kafka-basics/README.md) | [Concept doc](01-kafka-basics/docs/consumer-groups-with-offsets.md) |
| A collect endpoint | [02-ingestion-service](02-ingestion-service/README.md) | [Concept doc](02-ingestion-service/docs/collect-endpoint.md) |
| Request validation | [02-ingestion-service](02-ingestion-service/README.md) | [Concept doc](02-ingestion-service/docs/request-validation.md) |
| Stamping event time at the source | [02-ingestion-service](02-ingestion-service/README.md) | [Concept doc](02-ingestion-service/docs/stamping-event-time-at-the-source.md) |
| Publishing to Kafka | [02-ingestion-service](02-ingestion-service/README.md) | [Concept doc](02-ingestion-service/docs/publishing-to-kafka.md) |
| Reading Kafka as a stream | [03-streaming-basics](03-streaming-basics/README.md) | [Concept doc](03-streaming-basics/docs/reading-kafka-as-a-stream.md) |
| Parsing JSON with a schema | [03-streaming-basics](03-streaming-basics/README.md) | [Concept doc](03-streaming-basics/docs/parsing-json-with-a-schema.md) |
| Triggers and micro-batches | [03-streaming-basics](03-streaming-basics/README.md) | [Concept doc](03-streaming-basics/docs/triggers-and-micro-batches.md) |
| Output modes | [03-streaming-basics](03-streaming-basics/README.md) | [Concept doc](03-streaming-basics/docs/output-modes.md) |
| Checkpoints with restart | [03-streaming-basics](03-streaming-basics/README.md) | [Concept doc](03-streaming-basics/docs/checkpoints-with-restart.md) |
| Event time against processing time | [04-event-time](04-event-time/README.md) | [Concept doc](04-event-time/docs/event-time-against-processing-time.md) |
| Tumbling windows | [04-event-time](04-event-time/README.md) | [Concept doc](04-event-time/docs/tumbling-windows.md) |
| Sliding windows | [04-event-time](04-event-time/README.md) | [Concept doc](04-event-time/docs/sliding-windows.md) |
| Watermarks | [04-event-time](04-event-time/README.md) | [Concept doc](04-event-time/docs/watermarks.md) |
| Late events | [04-event-time](04-event-time/README.md) | [Concept doc](04-event-time/docs/late-events.md) |
| Session windows | [05-stateful](05-stateful/README.md) | [Concept doc](05-stateful/docs/session-windows.md) |
| Deduplication within a watermark | [05-stateful](05-stateful/README.md) | [Concept doc](05-stateful/docs/deduplication-within-a-watermark.md) |
| Custom per-user state | [05-stateful](05-stateful/README.md) | [Concept doc](05-stateful/docs/custom-per-user-state.md) |
| State timeouts | [05-stateful](05-stateful/README.md) | [Concept doc](05-stateful/docs/state-timeouts.md) |
| The state store | [05-stateful](05-stateful/README.md) | [Concept doc](05-stateful/docs/state-store.md) |
| Stream-static joins | [06-enrichment-and-sinks](06-enrichment-and-sinks/README.md) | [Concept doc](06-enrichment-and-sinks/docs/stream-static-joins.md) |
| Stream-stream joins | [06-enrichment-and-sinks](06-enrichment-and-sinks/README.md) | [Concept doc](06-enrichment-and-sinks/docs/stream-stream-joins.md) |
| foreachBatch | [06-enrichment-and-sinks](06-enrichment-and-sinks/README.md) | [Concept doc](06-enrichment-and-sinks/docs/foreachbatch.md) |
| Idempotent writes for exactly-once output | [06-enrichment-and-sinks](06-enrichment-and-sinks/README.md) | [Concept doc](06-enrichment-and-sinks/docs/idempotent-writes-for-exactly-once-output.md) |
| Partitioned Parquet output | [06-enrichment-and-sinks](06-enrichment-and-sinks/README.md) | [Concept doc](06-enrichment-and-sinks/docs/partitioned-parquet-output.md) |
| Progress metrics with a query listener | [07-operations](07-operations/README.md) | [Concept doc](07-operations/docs/progress-metrics-with-a-query-listener.md) |
| Rate limiting with maxOffsetsPerTrigger | [07-operations](07-operations/README.md) | [Concept doc](07-operations/docs/rate-limiting-with-maxoffsetspertrigger.md) |
| Shuffle partition sizing | [07-operations](07-operations/README.md) | [Concept doc](07-operations/docs/shuffle-partition-sizing.md) |
| Skewed keys | [07-operations](07-operations/README.md) | [Concept doc](07-operations/docs/skewed-keys.md) |
| Failure recovery | [07-operations](07-operations/README.md) | [Concept doc](07-operations/docs/failure-recovery.md) |

## Maintain the docs

Each concept has one named source region and a Markdown snippet marker. When changing an example, edit the source between its region markers, then regenerate the excerpt and its relative GitHub line link. Do not edit generated lines by hand.

```sh
python3 scripts/snippets.py
python3 scripts/snippets.py --check
python3 -m unittest discover -s scripts
```

The [GitHub Actions workflow](.github/workflows/snippets.yml) runs the tests and link/snippet check on every push and pull request.
