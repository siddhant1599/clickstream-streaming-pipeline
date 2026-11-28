package teaching;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.expr;
import static org.apache.spark.sql.functions.to_date;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.Trigger;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

public class Main {
    public static void main(String[] args) throws Exception {
        try (var demo = new Demo("Enrichment and sinks")) {
            String clickTopic = demo.topic("click");
            String conversionTopic = demo.topic("conversion");
            demo.send(clickTopic, "c1", "ana", "/buy", "10:00:00");
            demo.send(clickTopic, "c2", "lee", "/home", "10:00:00");
            demo.send(conversionTopic, "p1", "ana", "/paid", "10:00:12");
            var clicks = demo.read(clickTopic);
            var pages = demo.spark.createDataFrame(List.of(RowFactory.create("/buy", "Checkout")),
                    new StructType().add("page", DataTypes.StringType).add("label", DataTypes.StringType));
            var enriched = enrich(clicks, pages);
            var snapshots = new ArrayList<Row>();
            Demo.finish(forEachBatch(enriched, demo.path("checkpoints/enrichment"), snapshots));
            Demo.expect(snapshots.size() == 2 && snapshots.stream().anyMatch(
                    row -> "Checkout".equals(row.getAs("label"))), "Expected one labelled click");
            System.out.println("Stream-static join: /buy => Checkout");

            var matches = joinStreams(clicks, demo.read(conversionTopic));
            Demo.finish(matches.writeStream().format("memory").queryName("matched")
                    .trigger(Trigger.AvailableNow()).start());
            var joined = demo.spark.table("matched").collectAsList();
            Demo.expect(joined.size() == 1 && joined.get(0).getString(0).equals("c1")
                    && joined.get(0).getString(1).equals("p1"), "Expected only c1 + p1");
            System.out.println("Stream-stream match: c1 + p1");

            Path durable = Path.of(demo.path("output/batches"));
            // Use a fresh checkpoint for the second attempt to deliberately replay batch 0.
            for (int attempt = 1; attempt <= 2; attempt++) {
                Demo.finish(clicks.writeStream().trigger(Trigger.AvailableNow())
                        .option("checkpointLocation", demo.path("checkpoints/replay-" + attempt))
                        .foreachBatch((Dataset<Row> batch, Long id) -> writeOnce(batch, id, durable)).start());
            }
            long persisted = demo.spark.read().parquet(durable.resolve("batch-0").toString()).count();
            Demo.expect(persisted == 2, "Replaying batch 0 should leave exactly two persisted clicks");
            System.out.println("Replay left " + persisted + " durable rows");

            String parquet = demo.path("output/parquet");
            Demo.finish(partitionedParquet(clicks, demo.path("checkpoints/parquet"), parquet));
            Demo.expect(Files.isDirectory(Path.of(parquet, "event_date=2025-01-01"))
                    && demo.spark.read().parquet(parquet).count() == 2, "Expected two rows in the date partition");
            System.out.println("Partitioned Parquet: event_date=2025-01-01 (2 rows)");
        }
    }

    // region stream-static-joins
    static Dataset<Row> enrich(Dataset<Row> clicks, Dataset<Row> pages) {
        return clicks.join(pages, "page", "left_outer");
    }
    // endregion

    // region stream-stream-joins
    static Dataset<Row> joinStreams(Dataset<Row> clicks, Dataset<Row> conversions) {
        var c = clicks.withWatermark("eventTime", "1 minute").alias("c");
        var p = conversions.withWatermark("eventTime", "1 minute").alias("p");
        return c.join(p, expr("c.userId = p.userId AND p.eventTime >= c.eventTime"
                        + " AND p.eventTime <= c.eventTime + INTERVAL 1 MINUTE"))
                .select(col("c.eventId").as("click"), col("p.eventId").as("conversion"));
    }
    // endregion

    // region foreachbatch
    static StreamingQuery forEachBatch(Dataset<Row> rows, String checkpoint, List<Row> snapshots) throws Exception {
        return rows.writeStream().trigger(Trigger.AvailableNow())
                .option("checkpointLocation", checkpoint)
                .foreachBatch((Dataset<Row> batch, Long batchId) -> {
                    snapshots.addAll(batch.collectAsList());
                    System.out.println("foreachBatch processed batch " + batchId);
                }).start();
    }
    // endregion

    // region idempotent-writes-for-exactly-once-output
    static void writeOnce(Dataset<Row> batch, long batchId, Path root) throws Exception {
        Files.createDirectories(root);
        Path committed = root.resolve("batch-" + batchId);
        if (Files.exists(committed)) {
            System.out.println("Skipped committed batch " + batchId);
            return;
        }
        Path staging = root.resolve(".staging-" + batchId);
        batch.write().mode("overwrite").parquet(staging.toString());
        Files.move(staging, committed, java.nio.file.StandardCopyOption.ATOMIC_MOVE);
    }
    // endregion

    // region partitioned-parquet-output
    static StreamingQuery partitionedParquet(Dataset<Row> clicks, String checkpoint, String output) throws Exception {
        return clicks.withColumn("event_date", to_date(col("eventTime"))).writeStream()
                .format("parquet").partitionBy("event_date").option("checkpointLocation", checkpoint)
                .trigger(Trigger.AvailableNow()).start(output);
    }
    // endregion
}
