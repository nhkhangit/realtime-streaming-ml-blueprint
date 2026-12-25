package store.geometal;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.serialization.SimpleStringEncoder;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.StateRecoveryOptions;
import org.apache.flink.connector.file.sink.FileSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.sink.filesystem.bucketassigners.BasePathBucketAssigner;
import org.apache.flink.streaming.api.functions.sink.filesystem.rollingpolicies.OnCheckpointRollingPolicy;
import org.apache.flink.util.Collector;

/** A bounded replay. Keyed state lives for exactly one batch of orders. */
public final class Rewards {
    private static final int PARALLELISM = 2;

    public static class Payment {
        public long seq;
        public int shop;
        public long order;
        public long time;
        public int cents;
        public int points;

        public static Payment parse(String line) {
            String[] fields = line.split(",");
            Payment p = new Payment();
            p.seq = Long.parseLong(fields[0]);
            p.shop = Integer.parseInt(fields[2]);
            p.order = Long.parseLong(fields[3]);
            p.time = Long.parseLong(fields[4]);
            p.cents = Integer.parseInt(fields[5]);
            p.points = Integer.parseInt(fields[6]);
            return p;
        }
    }

    public static class Award extends KeyedProcessFunction<Integer, Payment, String>
            implements CheckpointedFunction, CheckpointListener {
        private final String directory;
        private final boolean drill;
        private final int pauseEvery;
        private transient MapState<Long, Integer> ledger;
        private transient ValueState<Long> latest;
        private transient ListState<Long> progress;
        private transient Map<Long, Long> snapshots;
        private long seen;
        private boolean first = true;

        Award(String root, boolean drill, int pauseEvery) {
            this.directory = root;
            this.drill = drill;
            this.pauseEvery = pauseEvery;
        }

        private void signal(String name, long count) throws Exception {
            int task = getRuntimeContext().getTaskInfo().getIndexOfThisSubtask();
            Path dest = Path.of(directory, name + "-" + task);
            Files.writeString(dest, Long.toString(count));
        }

        @Override
        public void open(OpenContext context) {
            ledger = getRuntimeContext().getMapState(
                    new MapStateDescriptor<>("points", Long.class, Integer.class));
            latest = getRuntimeContext().getState(new ValueStateDescriptor<>("latest", Long.class));
        }

        @Override
        public void processElement(Payment p, Context ctx, Collector<String> out) throws Exception {
            if (first) {
                signal(drill ? "started" : "resumed", seen);
                first = false;
            }
            Integer old = ledger.get(p.order);
            String outcome;
            if (old == null) {
                ledger.put(p.order, p.points);
                outcome = "applied";
            } else {
                outcome = old == p.points ? "duplicate" : "conflict";
            }

            Long high = latest.value();
            long skew = high == null ? 0 : Math.max(0, high - p.time);
            if (high == null || p.time > high) latest.update(p.time);
            int late = p.time <= ctx.timerService().currentWatermark() ? 1 : 0;
            int points = old == null ? p.points : 0;
            int alert = old == null && p.cents >= 99000 ? 1 : 0;
            out.collect(p.seq + "," + p.shop + "," + p.order + "," + outcome + ","
                    + points + "," + alert + "," + late + "," + skew);
            seen++;
            // Give a tiny fixture time to complete a real checkpoint before the crash.
            if (drill && seen % pauseEvery == 0) Thread.sleep(15);
        }

        @Override
        public void initializeState(FunctionInitializationContext context) throws Exception {
            snapshots = new HashMap<>();
            progress = context.getOperatorStateStore().getListState(
                    new ListStateDescriptor<>("records", Long.class));
            for (long n : progress.get()) seen += n;
        }

        @Override
        public void snapshotState(FunctionSnapshotContext context) throws Exception {
            progress.update(java.util.List.of(seen));
            snapshots.put(context.getCheckpointId(), seen);
        }

        @Override
        public void notifyCheckpointComplete(long id) throws Exception {
            Long count = snapshots.get(id);
            if (count != null) signal((drill ? "checkpoint-" : "committed-") + id, count);
            snapshots.keySet().removeIf(k -> k <= id);
        }
    }

    public static void main(String[] args) throws Exception {
        String broker = args[0];
        String topic = args[1];
        Path root = Path.of(args[2]).toAbsolutePath();
        boolean recover = args.length > 3;
        Configuration cfg = new Configuration();
        cfg.setString("rest.bind-address", "127.0.0.1");
        cfg.setString("rest.bind-port", "0");
        cfg.setString("taskmanager.memory.managed.size", "128m");
        if (recover) cfg.set(StateRecoveryOptions.SAVEPOINT_PATH, Path.of(args[3]).toUri().toString());
        var env = StreamExecutionEnvironment.createLocalEnvironment(PARALLELISM, cfg);
        env.enableCheckpointing(1500, CheckpointingMode.EXACTLY_ONCE);
        var checkpoint = env.getCheckpointConfig();
        checkpoint.setCheckpointStorage(root.resolve("checkpoints").toUri().toString());
        checkpoint.setExternalizedCheckpointRetention(
                ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
        env.getConfig().setAutoWatermarkInterval(100);
        var source = KafkaSource.<String>builder().setBootstrapServers(broker)
                .setGroupId(topic + "-awards").setTopics(topic)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setProperty("commit.offsets.on.checkpoint", "false")
                .setValueOnlyDeserializer(new SimpleStringSchema()).build();
        var sink = FileSink.forRowFormat(
                        new org.apache.flink.core.fs.Path(root.resolve("decisions").toUri()),
                        new SimpleStringEncoder<String>("UTF-8"))
                .withBucketAssigner(new BasePathBucketAssigner<String>())
                .withRollingPolicy(OnCheckpointRollingPolicy.build()).build();
        int rows = Integer.parseInt(Files.readString(root.resolve("sent")));
        env.fromSource(source, WatermarkStrategy.noWatermarks(), "delivery-log").uid("delivery-log")
                .map(Payment::parse).uid("payment")
                .assignTimestampsAndWatermarks(WatermarkStrategy.<Payment>forBoundedOutOfOrderness(
                        Duration.ofSeconds(5)).withTimestampAssigner((event, ts) -> event.time))
                .uid("delivery-time")
                .keyBy(p -> p.shop)
                .process(new Award(root.toString(), !recover, Math.max(10, rows / 1200)))
                .uid("award-once")
                .sinkTo(sink).uid("decisions");
        var job = env.executeAsync("Geometal reward reconciliation");
        if (!recover) {
            // The harness kills this JVM after a completed non-empty checkpoint.
            job.getJobExecutionResult().get();
            return;
        }
        long deadline = System.nanoTime() + Duration.ofMinutes(5).toNanos();
        try {
            while (System.nanoTime() < deadline) {
                if (job.getJobExecutionResult().isDone()) {
                    job.getJobExecutionResult().get();
                    throw new IllegalStateException("Stream stopped before reconciliation");
                }
                if (committedRows(root) == rows) return;
                Thread.sleep(150);
            }
            throw new IllegalStateException("Kafka log did not drain");
        } finally {
            job.cancel().get(30, java.util.concurrent.TimeUnit.SECONDS);
        }
    }

    // With OnCheckpointRollingPolicy only published part files are durable. Wait
    // for a full snapshot before counting, so a writer's in-flight files never count.
    private static long committedRows(Path root) throws Exception {
        long[] progress = new long[PARALLELISM];
        try (var files = Files.newDirectoryStream(root, "committed-*")) {
            for (Path path : files) {
                String value = Files.readString(path);
                if (value.isBlank()) continue;
                int index = Integer.parseInt(path.getFileName().toString().split("-")[2]);
                progress[index] = Math.max(progress[index], Long.parseLong(value));
            }
        }
        if (java.util.Arrays.stream(progress).sum() < Long.parseLong(Files.readString(root.resolve("sent")))) {
            return -1;
        }
        long lines = 0;
        try (var files = Files.newDirectoryStream(root.resolve("decisions"), "part-*")) {
            for (Path file : files) {
                try (var content = Files.lines(file)) {
                    lines += content.count();
                }
            }
        }
        return lines;
    }
}
