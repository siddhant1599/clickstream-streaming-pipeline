package teaching;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.session_window;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import org.apache.spark.api.java.function.MapFunction;
import org.apache.spark.api.java.function.MapGroupsWithStateFunction;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.streaming.GroupState;
import org.apache.spark.sql.streaming.GroupStateTimeout;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.Trigger;

public class Main {
    public static void main(String[] args) throws Exception {
        try (var demo = new Demo("Stateful streaming")) {
            String topic = demo.topic("state");
            demo.send(topic, "c1", "ana", "/home", "10:00:00");
            demo.send(topic, "c2", "ana", "/home", "10:00:10");
            demo.send(topic, "c2", "ana", "/home", "10:00:10");
            demo.send(topic, "c3", "ana", "/home", "10:02:00");
            var clicks = demo.read(topic);

            Demo.finish(sessions(clicks).writeStream().format("memory").queryName("sessions")
                    .outputMode("complete").trigger(Trigger.AvailableNow()).start());
            var counts = demo.spark.table("sessions").orderBy("count").collectAsList();
            Demo.expect(counts.size() == 2 && counts.get(0).getLong(2) == 1
                    && counts.get(1).getLong(2) == 3, "Expected session counts 1 and 3");
            System.out.println("Session click counts: 1, 3");

            Demo.finish(deduplicate(clicks).writeStream().format("memory").queryName("unique_clicks")
                    .trigger(Trigger.AvailableNow()).start());
            long unique = demo.spark.table("unique_clicks").count();
            Demo.expect(unique == 3, "Expected three unique click IDs");
            System.out.println("Unique click IDs: " + unique);

            var updates = new ArrayList<String>();
            String checkpoint = demo.path("checkpoints/users");
            var first = runUsers(clicks, checkpoint, updates);
            Demo.finish(first);
            long stored = stateRows(first);
            Demo.expect(stored == 1 && Files.isDirectory(Path.of(checkpoint, "state"))
                    && updates.contains("ana count=4"), "Expected persisted per-user state");
            System.out.println("State store rows before timeout: " + stored);

            demo.send(topic, "c4", "lee", "/home", "10:05:00");
            Demo.finish(runUsers(clicks, checkpoint, updates));
            Demo.expect(updates.contains("ana timed out"), "Expected event-time timeout");
            System.out.println("User updates: " + updates);
        }
    }

    // region session-windows
    static Dataset<Row> sessions(Dataset<Row> clicks) {
        return clicks.groupBy(col("userId"), session_window(col("eventTime"), "30 seconds"))
                .count();
    }
    // endregion

    // region deduplication-within-a-watermark
    static Dataset<Row> deduplicate(Dataset<Row> clicks) {
        return clicks.withWatermark("eventTime", "1 minute")
                .dropDuplicatesWithinWatermark("eventId");
    }
    // endregion

    static StreamingQuery runUsers(Dataset<Row> clicks, String checkpoint, List<String> updates) throws Exception {
        return clicks.withWatermark("eventTime", "30 seconds")
                .groupByKey((MapFunction<Row, String>) row -> row.getAs("userId"), Encoders.STRING())
                .mapGroupsWithState((MapGroupsWithStateFunction<String, Row, Long, String>) Main::withTimeout,
                        Encoders.LONG(), Encoders.STRING(), GroupStateTimeout.EventTimeTimeout())
                .writeStream().outputMode("update").trigger(Trigger.AvailableNow())
                .option("checkpointLocation", checkpoint)
                .foreachBatch((Dataset<String> batch, Long id) -> updates.addAll(batch.collectAsList()))
                .start();
    }

    record UserUpdate(long count, long latest) {}

    // region custom-per-user-state
    static UserUpdate countUser(Iterator<Row> clicks, GroupState<Long> state) {
        long count = state.exists() ? state.get() : 0;
        long latest = 0;
        while (clicks.hasNext()) {
            Row click = clicks.next();
            latest = Math.max(latest, click.<java.sql.Timestamp>getAs("eventTime").getTime());
            count++;
        }
        state.update(count);
        return new UserUpdate(count, latest);
    }
    // endregion

    // region state-timeouts
    static String withTimeout(String user, Iterator<Row> clicks, GroupState<Long> state) {
        if (state.hasTimedOut()) {
            state.remove();
            return user + " timed out";
        }
        var update = countUser(clicks, state);
        state.setTimeoutTimestamp(update.latest() + 60_000);
        return user + " count=" + update.count();
    }
    // endregion

    // region state-store
    static long stateRows(StreamingQuery query) {
        return Arrays.stream(query.lastProgress().stateOperators())
                .mapToLong(operator -> operator.numRowsTotal()).sum();
    }
    // endregion
}
