import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class RecoveryTest {
    private static final String BROKER = "127.0.0.1:9092";
    private static final String TOPIC = "ledger";
    private static final String SALE = "sale,shop,10000";

    // Wire order for this fixed fixture is event_id, account, cents.
    static void publish(String... records) throws Exception {
        Properties settings = new Properties();
        settings.setProperty("bootstrap.servers", BROKER);
        try (var producer = new KafkaProducer<>(settings, new StringSerializer(), new StringSerializer())) {
            for (String record : records) {
                producer.send(new ProducerRecord<>(TOPIC, 0, "shop", record)).get(20, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    @Timeout(150)
    void restoresOffsetBalanceAndSeenIds(@TempDir Path dir) throws Exception {
        Path trace = dir.resolve("observations.txt");
        publish(SALE);
        Configuration config = new Configuration();
        config.setString("restart-strategy.type", "fixed-delay");
        config.setString("restart-strategy.fixed-delay.attempts", "1");
        config.setString("restart-strategy.fixed-delay.delay", "250 ms");
        config.setString("execution.checkpointing.storage", "filesystem");
        config.setString("execution.checkpointing.dir", dir.resolve("snapshots").toUri().toString());
        var env = StreamExecutionEnvironment.createLocalEnvironment(1, config);
        env.setRuntimeMode(RuntimeExecutionMode.STREAMING);
        env.enableCheckpointing(500);

        // Offset 4 is exclusive. Only the first record exists at startup.
        var source = KafkaSource.<String>builder()
                .setBootstrapServers(BROKER)
                .setGroupId("recovery-test")
                .setTopics(TOPIC)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setBounded(OffsetsInitializer.offsets(Map.of(new TopicPartition(TOPIC, 0), 4L)))
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();
        env.fromSource(source, WatermarkStrategy.noWatermarks(), "ledger")
                .keyBy(row -> row.split(",")[1])
                .map(new Balance(trace.toString()))
                .sinkTo(new DiscardingSink<>());
        env.execute("Recover a refund from a completed checkpoint");

        List<String> observed = Files.readAllLines(trace);
        observed.forEach(System.out::println);
        assertEquals(List.of(
                "0 fresh sale 0 -> 10000",
                "checkpoint complete",
                "0 fresh refund1 10000 -> 8500",
                "1 restored refund1 10000 -> 8500",
                "1 restored sale 8500 -> 8500",
                "1 restored refund2 8500 -> 7500"), observed);
    }

    public static final class Balance extends RichMapFunction<String, Long>
            implements CheckpointedFunction, CheckpointListener {
        private final String trace;
        private transient ValueState<Long> total;
        private transient MapState<String, Long> seen;
        private transient boolean restored;
        private transient boolean saleProcessed;
        private transient boolean tailSent;
        private long firstSnapshot = Long.MAX_VALUE;

        Balance(String trace) {
            this.trace = trace;
        }

        @Override
        public void initializeState(FunctionInitializationContext context) {
            restored = context.isRestored();
        }

        @Override
        public void open(OpenContext context) {
            total = getRuntimeContext().getState(new ValueStateDescriptor<>("balance", Long.class));
            seen = getRuntimeContext().getMapState(
                    new MapStateDescriptor<>("ids", String.class, Long.class));
        }

        @Override
        public void snapshotState(FunctionSnapshotContext context) {
            if (saleProcessed) {
                firstSnapshot = Math.min(firstSnapshot, context.getCheckpointId());
            }
        }

        @Override
        public void notifyCheckpointComplete(long checkpointId) throws Exception {
            // A startup checkpoint can complete before the sale reaches this operator.
            if (!restored && !tailSent && checkpointId >= firstSnapshot) {
                tailSent = true;
                observe("checkpoint complete");
                publish("refund1,shop,-1500", SALE, "refund2,shop,-1000");
            }
        }

        @Override
        public Long map(String row) throws Exception {
            String[] fields = row.split(",");
            String id = fields[0];
            long cents = Long.parseLong(fields[2]);
            long before = total.value() == null ? 0L : total.value();
            if (!seen.contains(id)) {
                seen.put(id, cents);
                total.update(Math.addExact(before, cents));
            } else if (seen.get(id) != cents) {
                throw new IllegalArgumentException("Conflicting event " + id);
            }
            int attempt = getRuntimeContext().getTaskInfo().getAttemptNumber();
            observe(attempt + (restored ? " restored " : " fresh ") + id
                    + " " + before + " -> " + total.value());
            if (id.equals("sale")) saleProcessed = true;
            if (id.equals("refund1") && attempt == 0) {
                throw new IOException("Injected failure after applying the first refund");
            }
            return total.value();
        }

        // Diagnostic evidence only. The operator never reads this file to recover.
        private void observe(String row) throws IOException {
            Files.writeString(Path.of(trace), row + "\n",
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        }
    }
}
