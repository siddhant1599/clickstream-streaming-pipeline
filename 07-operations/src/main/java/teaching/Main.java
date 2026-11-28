package teaching;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.hash;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.pmod;
import static org.apache.spark.sql.functions.sum;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.StreamingQueryException;
import org.apache.spark.sql.streaming.StreamingQueryListener;
import org.apache.spark.sql.streaming.Trigger;

public class Main {
    private static final String FAILURE = "teaching failure before sink commit";

    public static void main(String[] args) throws Exception {
        try (var demo = new Demo("Operations")) {
            String topic = demo.topic("operations", 1);
            for (int i = 0; i < 5; i++) {
                demo.send(topic, "c" + i, i == 4 ? "lee" : "ana", "/home", "10:00:00");
            }
            var clicks = limited(demo.spark, topic);
            var listener = new Progress();
            var samples = new ArrayList<Long>();
            demo.spark.streams().addListener(listener);
            try {
                var limited = clicks.writeStream().queryName("limited").format("memory")
                        .trigger(Trigger.AvailableNow()).start();
                Demo.finish(limited);
                Demo.expect(listener.observed.await(10, TimeUnit.SECONDS), "Missing progress events");
                Arrays.stream(limited.recentProgress()).filter(p -> p.numInputRows() > 0)
                        .forEach(p -> samples.add(p.numInputRows()));
                Demo.expect(samples.equals(List.of(2L, 2L, 1L)), "Expected capped batches, got " + samples);
                System.out.println("Rate-limited input batches: " + samples);
            } finally {
                demo.spark.streams().removeListener(listener);
            }

            setShuffleSize(demo.spark, 3);
            var snapshot = demo.spark.table("limited");
            var grouped = snapshot.groupBy("userId").count();
            Demo.expect(grouped.javaRDD().getNumPartitions() == 3, "Expected three shuffle partitions");
            var salted = saltedCounts(snapshot);
            Demo.expect(salted.orderBy("userId").collectAsList().equals(grouped.orderBy("userId").collectAsList())
                    && salted.filter(col("userId").equalTo("ana")).first().getLong(1) == 4,
                    "Salted aggregation should preserve counts");
            System.out.println("Shuffle partitions: 3; hot user ana has 4 clicks after salting");
            recover(clicks, demo.path("checkpoints/recovery"));
        }
    }

    // region progress-metrics-with-a-query-listener
    static class Progress extends StreamingQueryListener {
        final CountDownLatch observed = new CountDownLatch(3);

        @Override public void onQueryStarted(QueryStartedEvent event) {}

        @Override public void onQueryProgress(QueryProgressEvent event) {
            var batch = event.progress();
            if ("limited".equals(batch.name()) && batch.numInputRows() > 0) {
                System.out.printf("Progress batch=%d input=%d durationMs=%s%n", batch.batchId(),
                        batch.numInputRows(), batch.durationMs().get("triggerExecution"));
                observed.countDown();
            }
        }

        @Override public void onQueryTerminated(QueryTerminatedEvent event) {}
    }
    // endregion

    // region rate-limiting-with-maxoffsetspertrigger
    static Dataset<Row> limited(SparkSession spark, String topic) {
        return Demo.parse(spark.readStream().format("kafka")
                .option("kafka.bootstrap.servers", Demo.BROKER).option("subscribe", topic)
                .option("startingOffsets", "earliest").option("maxOffsetsPerTrigger", 2).load());
    }
    // endregion

    // region shuffle-partition-sizing
    static void setShuffleSize(SparkSession spark, int partitions) {
        spark.conf().set("spark.sql.adaptive.enabled", false);
        spark.conf().set("spark.sql.shuffle.partitions", partitions);
    }
    // endregion

    // region skewed-keys
    static Dataset<Row> saltedCounts(Dataset<Row> clicks) {
        return clicks.withColumn("salt", pmod(hash(col("eventId")), lit(4)))
                .groupBy("userId", "salt").count()
                .groupBy("userId").agg(sum("count").as("count"));
    }
    // endregion

    // region failure-recovery
    static void recover(Dataset<Row> clicks, String checkpoint) throws Exception {
        List<Long> delivered = new ArrayList<>();
        try {
            Demo.finish(clicks.writeStream().trigger(Trigger.AvailableNow())
                    .option("checkpointLocation", checkpoint)
                    .foreachBatch((Dataset<Row> batch, Long id) -> {
                        if (id == 1) throw new IllegalStateException(FAILURE);
                        delivered.add(id);
                    }).start());
            throw new IllegalStateException("Expected demo failure");
        } catch (StreamingQueryException expected) {
            if (!expected.getMessage().contains(FAILURE)) throw expected;
        }
        Demo.expect(delivered.equals(List.of(0L)), "Expected batch 0 to commit before batch 1 failed");
        List<Long> recovered = new ArrayList<>();
        Demo.finish(clicks.writeStream().trigger(Trigger.AvailableNow())
                .option("checkpointLocation", checkpoint)
                .foreachBatch((Dataset<Row> batch, Long id) -> {
                    Demo.expect(batch.count() == (id == 1 ? 2 : 1), "Unexpected recovered range");
                    recovered.add(id);
                }).start());
        Demo.expect(recovered.equals(List.of(1L, 2L)), "Expected recovery without replaying batch 0");
        System.out.println("Failure recovery: skipped committed batch 0, retried batch 1, completed batch 2");
    }
    // endregion
}
