package teaching;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.from_json;

import java.util.ArrayList;
import java.util.List;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.DataStreamWriter;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.Trigger;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

public class Main {
    public static void main(String[] args) throws Exception {
        try (var demo = new Demo("Streaming basics")) {
            String topic = demo.topic("stream");
            demo.send(topic, "c1", "ana", "/home", "10:00:00");
            var clicks = parse(readKafka(demo.spark, topic));

            var counts = clicks.groupBy("page").count();
            var totals = mode(counts.writeStream().format("memory").queryName("page_totals"))
                    .trigger(microBatches()).start();
            Demo.finish(totals);
            Demo.expect(demo.spark.table("page_totals").first().getLong(1) == 1, "Expected one page count");
            System.out.println("Complete mode: /home=1");

            String checkpoint = demo.path("checkpoints/clicks");
            List<String> delivered = new ArrayList<>();
            Demo.finish(start(clicks, checkpoint, delivered));
            Demo.expect(delivered.equals(List.of("c1")), "First run should deliver c1");
            demo.send(topic, "c2", "ana", "/cart", "10:00:01");
            Demo.finish(start(clicks, checkpoint, delivered));
            Demo.expect(delivered.equals(List.of("c1", "c2")), "Restart should deliver only c2");
            System.out.println("Checkpoint deliveries: " + delivered + " (c2 only on restart)");
        }
    }

    // region reading-kafka-as-a-stream
    static Dataset<Row> readKafka(SparkSession spark, String topic) {
        return spark.readStream().format("kafka")
                .option("kafka.bootstrap.servers", Demo.BROKER)
                .option("subscribe", topic).option("startingOffsets", "earliest")
                .load();
    }
    // endregion

    // region parsing-json-with-a-schema
    static Dataset<Row> parse(Dataset<Row> kafka) {
        var schema = new StructType()
                .add("eventId", DataTypes.StringType)
                .add("userId", DataTypes.StringType)
                .add("page", DataTypes.StringType)
                .add("eventTime", DataTypes.TimestampType);
        return kafka.select(from_json(col("value").cast("string"), schema).as("click"))
                .select("click.*");
    }
    // endregion

    // region triggers-and-micro-batches
    static Trigger microBatches() {
        return Trigger.AvailableNow();
    }
    // endregion

    // region output-modes
    static DataStreamWriter<Row> mode(DataStreamWriter<Row> aggregated) {
        return aggregated.outputMode("complete");
    }
    // endregion

    // region checkpoints-with-restart
    static StreamingQuery start(Dataset<Row> clicks, String checkpoint, List<String> delivered) throws Exception {
        return clicks.writeStream().option("checkpointLocation", checkpoint)
                .trigger(microBatches()).foreachBatch((Dataset<Row> batch, Long batchId) -> {
                    batch.select("eventId").collectAsList().forEach(row -> delivered.add(row.getString(0)));
                    System.out.println("Finished micro-batch " + batchId);
                }).start();
    }
    // endregion
}
