package teaching;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.current_timestamp;
import static org.apache.spark.sql.functions.window;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.Trigger;

public class Main {
    public static void main(String[] args) throws Exception {
        try (var demo = new Demo("Event time")) {
            String topic = demo.topic("event-time");
            demo.send(topic, "c1", "ana", "/home", "10:00:10");
            demo.send(topic, "c2", "ana", "/home", "10:00:40");
            var clicks = demo.read(topic);

            var times = snapshot(withBothClocks(clicks), "clocks");
            Demo.expect(times.size() == 2 && times.stream().allMatch(
                    row -> row.getTimestamp(1).before(row.getTimestamp(2))), "Expected historical event times");
            System.out.println("Clock comparison: event time precedes processing time");
            var tumbling = snapshot(tumbling(clicks), "tumbling");
            var sliding = snapshot(sliding(clicks), "sliding");
            Demo.expect(tumbling.size() == 1 && tumbling.get(0).getLong(1) == 2
                    && sliding.size() == 3, "Expected one tumbling and three sliding windows");
            System.out.println("Tumbling windows: 1; sliding windows: 3");

            var closed = new ArrayList<Row>();
            String checkpoint = demo.path("checkpoints/final-windows");
            Demo.finish(finalWindows(clicks, checkpoint, closed));
            demo.send(topic, "advance", "ana", "/home", "10:05:00");
            Demo.finish(finalWindows(clicks, checkpoint, closed));

            // region late-events
            demo.send(topic, "too-late", "ana", "/home", "10:00:20");
            var lateQuery = finalWindows(clicks, checkpoint, closed);
            Demo.finish(lateQuery);
            long dropped = Arrays.stream(lateQuery.recentProgress())
                    .flatMap(progress -> Arrays.stream(progress.stateOperators()))
                    .mapToLong(operator -> operator.numRowsDroppedByWatermark()).sum();
            // endregion
            Demo.expect(closed.size() == 1 && closed.get(0).getLong(1) == 2 && dropped == 1,
                    "Expected one closed window with two clicks and one late drop");
            System.out.println("Closed 10:00 window: 2 clicks; dropped late events: " + dropped);
        }
    }

    static List<Row> snapshot(Dataset<Row> rows, String name) throws Exception {
        var mode = name.equals("clocks") ? "append" : "complete";
        Demo.finish(rows.writeStream().format("memory").queryName(name)
                .outputMode(mode).trigger(Trigger.AvailableNow()).start());
        return rows.sparkSession().table(name).collectAsList();
    }

    // region event-time-against-processing-time
    static Dataset<Row> withBothClocks(Dataset<Row> clicks) {
        return clicks.select(col("eventId"), col("eventTime"), current_timestamp().as("processingTime"));
    }
    // endregion

    // region tumbling-windows
    static Dataset<Row> tumbling(Dataset<Row> clicks) {
        return clicks.groupBy(window(col("eventTime"), "1 minute")).count();
    }
    // endregion

    // region sliding-windows
    static Dataset<Row> sliding(Dataset<Row> clicks) {
        return clicks.groupBy(window(col("eventTime"), "1 minute", "30 seconds")).count();
    }
    // endregion

    // region watermarks
    static Dataset<Row> withWatermark(Dataset<Row> clicks) {
        return clicks.withWatermark("eventTime", "1 minute");
    }
    // endregion

    static StreamingQuery finalWindows(Dataset<Row> clicks, String checkpoint, List<Row> closed) throws Exception {
        return tumbling(withWatermark(clicks)).writeStream().outputMode("append")
                .option("checkpointLocation", checkpoint).trigger(Trigger.AvailableNow())
                .foreachBatch((Dataset<Row> batch, Long id) -> closed.addAll(batch.collectAsList()))
                .start();
    }
}
