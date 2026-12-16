package cn.ship716.nav.cluster;



import cn.ship716.nav.agent.NavigationReviewAgent;
import cn.ship716.nav.agent.Phase2AsyncReviewFunction;
import org.apache.flink.streaming.api.datastream.AsyncDataStream;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import cn.ship716.nav.contract.FusionConfig;

import cn.ship716.nav.fusion.*;

import cn.ship716.nav.replay.*;

import com.fasterxml.jackson.databind.JsonNode;

import com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.flink.agents.api.AgentsExecutionEnvironment;

import static org.apache.flink.agents.api.configuration.AgentConfigOptions.*;

import org.apache.flink.api.common.RuntimeExecutionMode;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;

import org.apache.flink.api.common.typeinfo.Types;

import org.apache.flink.api.connector.sink2.*;

import org.apache.flink.api.connector.source.*;

import org.apache.flink.api.java.tuple.Tuple2;

import org.apache.flink.api.java.tuple.Tuple3;

import org.apache.flink.configuration.Configuration;

import org.apache.flink.configuration.RestartStrategyOptions;

import org.apache.flink.core.io.InputStatus;

import org.apache.flink.core.io.SimpleVersionedSerializer;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import org.apache.kafka.clients.consumer.KafkaConsumer;

import org.apache.kafka.clients.producer.ProducerRecord;

import org.apache.kafka.common.TopicPartition;



import java.io.*;

import java.nio.file.*;

import java.time.Duration;

import java.util.*;

import java.util.concurrent.*;



import static cn.ship716.nav.cluster.KafkaSupport.*;



/** Cluster entry point. The keyed fast lane is the sole revision authority. */

public final class ClusterNavigationJob {

    private static final String RADAR_AND_JOURNAL = "navigation-journal";
    private static final String DEFAULT_DETECT_URLS =

            "http://192.168.225.76:18080,http://192.168.225.77:18080,http://192.168.225.78:18080";



    static final class DetectionInputRouter extends ProcessFunction<Tuple3<String, String, String>, Tuple3<String, String, String>> {
        static final OutputTag<Tuple3<String, String, String>> DIRECT = new OutputTag<>("direct-fusion-input") {};

        @Override public void processElement(Tuple3<String, String, String> row, Context ctx,
                                             Collector<Tuple3<String, String, String>> out) throws IOException {
            if (FastLaneEnvelope.isImageEnvelope(JSON, row.f2)) {
                out.collect(row);
            } else {
                ctx.output(DIRECT, row);
            }
        }
    }

    static Map<String, String> parseOptions(String[] args) {

        return options(args, "bootstrap", "scenario", "scenario-id", "run-id", "detect-url", "visual-url", "llm-url", "llm-configured", "vlm-configured", "config",

                "checkpoint-dir", "checkpoint-interval-ms", "restart-attempts", "clip-slices", "out-dir", "enable-fa", "raw-jpeg", "bounded", "expected-clips", "idle-timeout-ms", "clip-finish-timeout-ms", "action-state-kafka", "enable-entity-stream", "entity-topic", "replay-image-offset", "replay-radar-offset", "run-journal-start-offset");

    }



    public static void main(String[] args) throws Exception {

        var options = parseOptions(args);

        String bootstrap = options.getOrDefault("bootstrap", BOOTSTRAP);

        String scenario = options.containsKey("scenario-id") ? options.get("scenario-id") : required(options, "scenario");

        String run = required(options, "run-id");

        if (!scenario.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")) throw new IllegalArgumentException("Unsafe scenario-id");

        key(scenario, run);

        if (!run.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")) throw new IllegalArgumentException("Unsafe run-id");

        var config = (options.containsKey("config") ? FusionConfig.fromJson(Files.readString(Path.of(options.get("config"))))

                : new FusionConfig()).validate();

        boolean fa = flag(options, "enable-fa", true), bounded = flag(options, "bounded", true);

        int expected = Integer.parseInt(options.getOrDefault("expected-clips", "0"));

        var timeouts = ReplayTimeouts.from(options);
        // Capture once before a new run publishes anything. Reuse the same floor on recovery.
        Long runJournalFloor = options.containsKey("run-journal-start-offset")
                ? Long.valueOf(options.get("run-journal-start-offset")) : null;
        if (runJournalFloor != null && runJournalFloor < 0) throw new IllegalArgumentException("Invalid run journal floor");

        if (expected < 0) throw new IllegalArgumentException("Invalid clip count or idle timeout");

        String token = UUID.randomUUID().toString();

        String output = options.containsKey("out-dir") ? Path.of(options.get("out-dir")).resolve(run).toString() : null;

        String entityStream = flag(options, "enable-entity-stream", options.containsKey("entity-topic"))
                ? entityTopic(options.getOrDefault("entity-topic", ENTITY_V2)) : null;
        var flink = new Configuration();

        int restartAttempts = Integer.parseInt(options.getOrDefault("restart-attempts", "3"));

        long checkpointInterval = Long.parseLong(options.getOrDefault("checkpoint-interval-ms", "8000"));

        if (restartAttempts < 0 || checkpointInterval < 1) throw new IllegalArgumentException("Invalid checkpoint/restart settings");

        flink.set(RestartStrategyOptions.RESTART_STRATEGY, "fixed-delay");

        flink.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS, restartAttempts);

        flink.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_DELAY, Duration.ofSeconds(2));

        if (options.containsKey("checkpoint-dir")) {

            flink.setString("execution.checkpointing.storage", "filesystem");

            flink.setString("execution.checkpointing.dir", required(options, "checkpoint-dir").replaceAll("/+$", "") + "/" + run);

        }

        var env = StreamExecutionEnvironment.getExecutionEnvironment(flink);

        env.setParallelism(1);

        env.setRuntimeMode(RuntimeExecutionMode.STREAMING);

        env.setBufferTimeout(0);

        if (options.containsKey("checkpoint-dir")) {

            env.enableCheckpointing(checkpointInterval);

        }

        var replayOffsets = new java.util.HashMap<String, Long>();
        for (var entry : Map.of(IMAGE, "replay-image-offset", RADAR, "replay-radar-offset").entrySet()) {
            if (options.containsKey(entry.getValue())) {
                long offset = Long.parseLong(options.get(entry.getValue()));
                if (offset < 0) throw new IllegalArgumentException("Negative offset for " + entry.getKey());
                replayOffsets.put(entry.getKey(), offset);
            }
        }

        var sourceType = Types.<Tuple3<String, String, String>>TUPLE(Types.STRING, Types.STRING, Types.STRING);
        var events = env.fromSource(new ReplaySource(bootstrap, scenario, run, token, bounded, expected, timeouts,
                        replayOffsets, ReplayLane.IMAGE), WatermarkStrategy.noWatermarks(), "KafkaImageSource", sourceType);
        // No edge from this source to the image router/YOLO async buffer. Each lane preserves its
        // own Kafka order; the fast lane aligns radar by event time rather than image sequence.
        var radarSource = env.fromSource(new ReplaySource(bootstrap, scenario, run, token, bounded, expected, timeouts,
                        replayOffsets, ReplayLane.RADAR), WatermarkStrategy.noWatermarks(), "KafkaRadarSource", sourceType)
                .slotSharingGroup(RADAR_AND_JOURNAL).disableChaining();
        var radar = AsyncDataStream.orderedWait(radarSource, new RadarPreparation(config), 60,
                        java.util.concurrent.TimeUnit.SECONDS, 12)
                .returns(sourceType).name("Prepare radar scans").slotSharingGroup(RADAR_AND_JOURNAL);

        var bridge = new ClusterBridge(bootstrap, scenario, run, token, fa, config.slowQueueCapacity + config.slowConcurrency, runJournalFloor);

        String detectUrl = options.getOrDefault("detect-url", DEFAULT_DETECT_URLS);

        boolean rawJpeg = flag(options, "raw-jpeg", false);

        var route = events.process(new DetectionInputRouter()).name("Route scans around YOLO");
        var detector = new ParallelDetectionFunction.Async(config, detectUrl, rawJpeg);
        var detected = AsyncDataStream.unorderedWait(route.rebalance(), detector, detector.timeoutMs(),
                        java.util.concurrent.TimeUnit.MILLISECONDS, ParallelDetectionFunction.Async.MAX_IN_FLIGHT_PER_SUBTASK)
                .returns(Types.TUPLE(Types.STRING, Types.STRING, Types.STRING))
                .setParallelism(3).name("Parallel YOLO detection");

        var fused = detected.union(route.getSideOutput(DetectionInputRouter.DIRECT), radar)
                .keyBy(row -> Tuple2.of(row.f0, row.f1),

                        Types.<Tuple2<String, String>>TUPLE(Types.STRING, Types.STRING))

                .process(new FastLaneFusionFunction(config, detectUrl, rawJpeg, bridge, true, true, bounded),

                        Types.<Tuple2<String, String>>TUPLE(Types.STRING, Types.STRING))

                .name("Authoritative fast lane");

        var journal = fused.process(new ResultRouter()).name("Route alerts and journals");
        journal.getSideOutput(ResultRouter.ALERTS)
                .sinkTo(new OutputSink(bootstrap, scenario, run, output, OutputLane.ALERT, null, null))
                .name("Kafka real-time alerts").disableChaining();
        journal.sinkTo(new OutputSink(bootstrap, scenario, run, output, OutputLane.JOURNAL, entityStream, runJournalFloor))
                .name("Kafka fusion journal").slotSharingGroup(RADAR_AND_JOURNAL);

        String name = "ClusterNavigationJob " + scenario + "/" + run;

        if (!fa) { env.execute(name); return; }

        var agents = AgentsExecutionEnvironment.getExecutionEnvironment(env);

        var settings = agents.getConfig();

        settings.setStr(NavigationReviewAgent.DISTRIBUTED_CONFIG, JSON.writeValueAsString(config));

        settings.setStr(NavigationReviewAgent.DISTRIBUTED_VISUAL_URL,

                options.getOrDefault("visual-url", "http://127.0.0.1:18185"));

        String llmUrl = options.getOrDefault("llm-url", "http://127.0.0.1:18190/v1");

        settings.setStr(NavigationReviewAgent.DISTRIBUTED_LLM_URL, llmUrl);

        settings.setBool(NavigationReviewAgent.DISTRIBUTED_LLM_CONFIGURED,

                flag(options, "llm-configured", true));

        settings.setBool(NavigationReviewAgent.DISTRIBUTED_VLM_CONFIGURED,
                flag(options, "vlm-configured", true));
        if (flag(options, "action-state-kafka", true)) {

            settings.set(ACTION_STATE_STORE_BACKEND, "kafka");

            settings.set(KAFKA_BOOTSTRAP_SERVERS, bootstrap);

            settings.set(KAFKA_ACTION_STATE_TOPIC, ACTIONS);

            settings.set(KAFKA_ACTION_STATE_TOPIC_NUM_PARTITIONS, 1);

        }

        var reviewed = AsyncDataStream.unorderedWait(fused.getSideOutput(FastLaneFusionFunction.REVIEWS),
                new Phase2AsyncReviewFunction(config, options.getOrDefault("visual-url", "http://127.0.0.1:18185"), llmUrl,
                        flag(options, "vlm-configured", true), flag(options, "llm-configured", true)),
                Math.max(7_000, config.slowTimeoutMs + 250), java.util.concurrent.TimeUnit.MILLISECONDS, 64)
                .returns(Types.TUPLE(Types.STRING, Types.STRING, Types.STRING))
                .setParallelism(1).name("Bounded FA-04 review I/O");
        agents.fromDataStream(reviewed,

                new org.apache.flink.api.java.functions.KeySelector<Tuple3<String, String, String>, Tuple2<String, String>>() {

                    @Override public Tuple2<String, String> getKey(Tuple3<String, String, String> row) {

                        return Tuple2.of(row.f0, row.f1);

                    }})

                .apply(new NavigationReviewAgent(llmUrl)).toDataStream(Types.STRING)

                .map(body -> Tuple2.of("fa_reviews", body), Types.<Tuple2<String, String>>TUPLE(Types.STRING, Types.STRING))

                .sinkTo(new OutputSink(bootstrap, scenario, run, output, OutputLane.REVIEW, null, null)).name("FA revision Kafka feedback");

        agents.execute(name);

    }



    static final class RadarPreparation extends org.apache.flink.streaming.api.functions.async.RichAsyncFunction<
            Tuple3<String, String, String>, Tuple3<String, String, String>> {
        private final FusionConfig config;
        private transient java.util.concurrent.ExecutorService workers;

        RadarPreparation(FusionConfig config) {
            this.config = config;
        }

        @Override public void open(org.apache.flink.api.common.functions.OpenContext context) {
            int threads = Math.max(1, Math.min(2, Runtime.getRuntime().availableProcessors() - 1));
            workers = java.util.concurrent.Executors.newFixedThreadPool(threads, work -> {
                var thread = new Thread(work, "radar-preparation");
                thread.setDaemon(true);
                return thread;
            });
        }

        @Override public void asyncInvoke(Tuple3<String, String, String> row,
                org.apache.flink.streaming.api.functions.async.ResultFuture<Tuple3<String, String, String>> result) {
            String wire = row.f2;
            if (wire.startsWith(FastLaneFusionFunction.RADAR_END_PREFIX)) {
                result.complete(List.of(row));
                return;
            }
            boolean ordered = wire.startsWith(FastLaneFusionFunction.RADAR_ORDERED_ARRIVAL_PREFIX);
            String prefix = ordered ? FastLaneFusionFunction.RADAR_ORDERED_ARRIVAL_PREFIX : FastLaneFusionFunction.RADAR_ARRIVAL_PREFIX;
            if (!wire.startsWith(prefix)) {
                result.completeExceptionally(new IOException("Unexpected radar source envelope"));
                return;
            }
            String scenario = row.f0;
            String run = row.f1;
            workers.execute(() -> {
                try {
                    String prepared = cn.ship716.nav.fusion.RadarArrivalCodec.encode(wire.substring(prefix.length()), ordered, config);
                    result.complete(List.of(Tuple3.of(scenario, run, prepared)));
                } catch (Exception failure) {
                    result.completeExceptionally(failure);
                }
            });
        }

        @Override public void close() {
            workers.shutdownNow();
        }
    }

    static final class ClusterBridge implements ReviewBridge, AutoCloseable {

        private final KafkaRevisionTransport transport;

        private final String token;

        private final boolean enabled;

        private final int capacity;

        private transient Set<String> outstanding;



        ClusterBridge(String bootstrap, String scenario, String run, String token, boolean enabled, int capacity, Long runJournalFloor) {

            transport = new KafkaRevisionTransport(bootstrap, scenario, run, runJournalFloor);

            this.token = token;

            this.enabled = enabled;

            this.capacity = capacity;

        }

        private Set<String> outstanding() {

            if (outstanding == null) outstanding = new HashSet<>();

            return outstanding;

        }

        @Override public boolean reviewsEnabled() { return enabled; }

        @Override public boolean admit(String scenario, String run, String attempt) {

            return enabled && outstanding().size() < capacity && outstanding().add(attempt);

        }

        @Override public boolean admit(ReviewInput input) {
            int limit = input.anomaly().type() == cn.ship716.nav.contract.AnomalyEvent.Type.OCCLUSION_RELINK
                    ? capacity : Math.max(1, capacity / 3);
            return enabled && outstanding().size() < limit && outstanding().add(input.attemptId());
        }

        @Override public void complete(String scenario, String run, String attempt) { outstanding().remove(attempt); }

        @Override public boolean hasOutstanding(String scenario, String run) { return !outstanding().isEmpty(); }

        @Override public String pollReviewResult(String scenario, String run) { return null; }

        @Override public boolean offerRevision(Submission submission) { return transport.offerRevision(submission); }

        @Override public java.util.List<cn.ship716.nav.contract.RevisionReceipt> loadCommittedReceipts() { return transport.loadCommittedReceipts(); }

        @Override public Submission pollRevision(String scenario, String run) {

            Submission value = transport.pollRevision(scenario, run);

            if (value != null) complete(scenario, run, value.reviewId());

            return value;

        }

        @Override public Set<String> outstandingSnapshot() { return Set.copyOf(outstanding()); }

        @Override public void restoreOutstanding(Set<String> attempts) { outstanding().addAll(attempts); }

        @Override public void clipFinished(String scenario, String run, String clip) {

            confirmFinished(scenario, run, clip, "");

        }

        @Override public void confirmFinished(String scenario, String run, String clip, String probe) {

            if (!transport.offerPayload(Map.of("kind", "clip_finished", "token", token, "clip", clip, "probe", probe)))

                throw new IllegalStateException("Could not queue clip acknowledgement " + clip);

        }

        @Override public void close() { transport.close(); }

    }



    record ReplayTimeouts(long idleMs, long clipFinishMs) implements java.io.Serializable {

        static ReplayTimeouts from(Map<String, String> options) {

            long idleMs = Long.parseLong(options.getOrDefault("idle-timeout-ms", "60000"));

            if (idleMs < 1000) throw new IllegalArgumentException("Invalid clip count or idle timeout");

            long clipFinishMs = Long.parseLong(options.getOrDefault("clip-finish-timeout-ms",

                    Long.toString(Math.max(idleMs, 300_000L))));

            if (clipFinishMs <= 0) throw new IllegalArgumentException("clip-finish-timeout-ms must be positive");

            return new ReplayTimeouts(idleMs, clipFinishMs);

        }



        boolean clipFinishExpired(long elapsedNanos) {

            return elapsedNanos >= TimeUnit.MILLISECONDS.toNanos(clipFinishMs);

        }



        boolean idleExpired(long elapsedNanos, boolean beforeFirstReplay) {

            return elapsedNanos >= TimeUnit.MILLISECONDS.toNanos(beforeFirstReplay ? Math.max(90_000L, idleMs) : idleMs);

        }

    }



    enum ReplayLane {
        LEGACY, IMAGE, RADAR;

        List<String> topics() {
            return switch (this) {
                case LEGACY -> List.of(KafkaSupport.IMAGE, KafkaSupport.RADAR, REVISION);
                case IMAGE -> List.of(KafkaSupport.IMAGE, REVISION);
                case RADAR -> List.of(KafkaSupport.RADAR);
            };
        }
    }

    record ReplaySource(String bootstrap, String scenario, String run, String token, boolean bounded,

                                int expected, ReplayTimeouts timeouts, Map<String, Long> replayOffsets, ReplayLane lane, long radarLagMs)

            implements Source<Tuple3<String, String, String>, ReplaySplit, Boolean> {

        ReplaySource(String bootstrap,String scenario,String run,String token,boolean bounded,int expected,
                     ReplayTimeouts timeouts,Map<String,Long> offsets,ReplayLane lane) {
            this(bootstrap,scenario,run,token,bounded,expected,timeouts,offsets,lane,0);
        }
        ReplaySource(String bootstrap, String scenario, String run, String token, boolean bounded,
                     int expected, ReplayTimeouts timeouts, Map<String, Long> replayOffsets) {
            this(bootstrap, scenario, run, token, bounded, expected, timeouts, replayOffsets, ReplayLane.LEGACY);
        }

        @Override public Boundedness getBoundedness() { return bounded ? Boundedness.BOUNDED : Boundedness.CONTINUOUS_UNBOUNDED; }

        @Override public SourceReader<Tuple3<String, String, String>, ReplaySplit> createReader(SourceReaderContext ctx) {

            return new ReplayReader(this);

        }

        @Override public SplitEnumerator<ReplaySplit, Boolean> createEnumerator(SplitEnumeratorContext<ReplaySplit> ctx) {

            return enumerator(ctx, false);

        }

        private SplitEnumerator<ReplaySplit, Boolean> enumerator(SplitEnumeratorContext<ReplaySplit> ctx, boolean restored) {

            return new SplitEnumerator<>() {

                private boolean assigned = restored;

                private ReplaySplit returned;

                @Override public void start() {}

                @Override public void handleSplitRequest(int subtask, String host) { addReader(subtask); }

                @Override public void addSplitsBack(List<ReplaySplit> splits, int subtask) {

                    if (!splits.isEmpty()) {

                        returned = splits.get(0);

                        assigned = false;

                        if (ctx.registeredReaders().containsKey(subtask)) addReader(subtask);

                    }

                }

                @Override public void addReader(int subtask) {

                    if (!assigned && subtask == 0) {

                        ctx.assignSplit(returned == null ? ReplaySplit.initial() : returned, subtask);

                        returned = null;

                        assigned = true;

                    }

                    ctx.signalNoMoreSplits(subtask);

                }

                @Override public Boolean snapshotState(long checkpointId) { return assigned; }

                @Override public void close() {}

            };

        }

        @Override public SplitEnumerator<ReplaySplit, Boolean> restoreEnumerator(SplitEnumeratorContext<ReplaySplit> ctx, Boolean state) {

            return enumerator(ctx, state);

        }

        @Override public SimpleVersionedSerializer<ReplaySplit> getSplitSerializer() { return new ReplaySplitSerializer(); }

        @Override public SimpleVersionedSerializer<Boolean> getEnumeratorCheckpointSerializer() {

            return new SimpleVersionedSerializer<>() {

                @Override public int getVersion() { return 2; }

                @Override public byte[] serialize(Boolean value) { return new byte[]{(byte) (value ? 1 : 0)}; }

                @Override public Boolean deserialize(int version, byte[] bytes) throws IOException {

                    if (version == 1 && bytes.length == 0) return true;

                    if (version != 2 || bytes.length != 1) throw new IOException("Invalid replay enumerator checkpoint");

                    return bytes[0] != 0;

                }

            };

        }

    }



    record ReplaySplit(long next, int completed, Set<String> acknowledged, String waiting,

                               boolean terminal, NavInputEvent last, long nextSeq) implements SourceSplit {

        static ReplaySplit initial() { return new ReplaySplit(0, 0, Set.of(), null, false, null, 0L); }

        @Override public String splitId() { return "kafka-navigation"; }

    }

    static final class ReplaySplitSerializer implements SimpleVersionedSerializer<ReplaySplit> {

        @Override public int getVersion() { return 2; }

        @Override public byte[] serialize(ReplaySplit split) throws IOException { return JSON.writeValueAsBytes(split); }

        @Override public ReplaySplit deserialize(int version, byte[] bytes) throws IOException {

            if (version == 1 && bytes.length == 0) return ReplaySplit.initial();

            if (version != 2) throw new IOException("Unsupported replay split checkpoint " + version);

            return JSON.readValue(bytes, ReplaySplit.class);

        }

    }



    private static final class ReplayReader implements SourceReader<Tuple3<String, String, String>, ReplaySplit> {

        private final ReplaySource source;

        private final TreeMap<Long, JsonNode> pending = new TreeMap<>();

        private final Set<String> acknowledged = new HashSet<>();

        private final String key;

        private KafkaConsumer<String, String> consumer;

        private CompletableFuture<List<TopicPartition>> discovery;

        private CompletableFuture<Void> available = CompletableFuture.completedFuture(null);

        private boolean assigned, noMore, terminal, activeAssigned;

        private String waiting, ackProbe = "";

        private NavInputEvent last;

        private long next, activity = System.nanoTime(), tick, waitStarted;

        private int completed;

        private long nextSeq;
        private long staleRadar;



        ReplayReader(ReplaySource source) { this.source = source; key = key(source.scenario, source.run); }

        @Override public void start() {}

        @Override public void addSplits(List<ReplaySplit> splits) {

            if (splits.size() != 1 || assigned) throw new IllegalStateException("Expected one replay split");

            var split = splits.get(0);

            assigned = true;

            next = split.next();

            nextSeq = split.nextSeq();

            completed = split.completed();

            acknowledged.addAll(split.acknowledged());

            waiting = split.waiting();

            terminal = split.terminal();

            last = split.last();

            waitStarted = System.nanoTime();

            if (waiting != null) ackProbe = UUID.randomUUID().toString();

            discovery = CompletableFuture.supplyAsync(() -> {

                try (var metadata = consumer(source.bootstrap)) {

                    var all = new ArrayList<TopicPartition>();

                    for (String topic : source.lane.topics()) {

                        var list = metadata.partitionsFor(topic, Duration.ofSeconds(15));

                        if (list.isEmpty()) throw new IllegalStateException("Missing " + topic);

                        list.forEach(p -> all.add(new TopicPartition(topic, p.partition())));

                    }

                    return all;

                }

            });

        }

        @Override public void notifyNoMoreSplits() { noMore = true; }

        @Override public List<ReplaySplit> snapshotState(long checkpointId) { return assigned ? List.of(new ReplaySplit(next, completed, Set.copyOf(acknowledged), waiting, terminal, last, nextSeq)) : List.of(); }

        @Override public CompletableFuture<Void> isAvailable() { return available; }

        @Override public void close() { if (consumer != null) consumer.close(Duration.ofSeconds(2)); }



        @Override public InputStatus pollNext(ReaderOutput<Tuple3<String, String, String>> out) throws Exception {

            if (!assigned) return noMore ? InputStatus.END_OF_INPUT : pause();

            if (source.bounded && terminal && waiting == null) return InputStatus.END_OF_INPUT;

            if (!activeAssigned) {

                if (!discovery.isDone()) return pause();

                consumer = consumer(source.bootstrap);

                var partitions = discovery.get();

                consumer.assign(partitions);

                consumer.seekToBeginning(partitions);
                for (var partition : partitions) {
                    var offset = source.replayOffsets.get(partition.topic());
                    if (offset == null) continue;
                    if (partition.partition() != 0 || partitions.contains(new TopicPartition(partition.topic(), 1))) {
                        throw new IOException("Explicit replay offsets require a single partition for " + partition.topic());
                    }
                    consumer.seek(partition, offset);
                }

                activeAssigned = true;

                activity = System.nanoTime();

            }

            long now = System.nanoTime();

            var ready = nextReady();

            if (ready == null) {

                for (int batch = 0; batch <= 32; batch++) {

                    var records = consumer.poll(Duration.ZERO);

                    if (!records.isEmpty()) activity = System.nanoTime();

                    for (var record : records) {

                        if (!key.equals(record.key()) || record.value() == null) continue;

                        JsonNode body;
                        if (source.lane == ReplayLane.RADAR) {
                            body = indexedRadarEnvelope(record);
                            if (body == null) body = radarReplayEnvelope(record.value());
                            if(source.radarLagMs>0)((ObjectNode)body).put("_brokerRadarMs",record.timestamp());
                        } else {
                            body = JSON.readTree(record.value());
                            if (!source.bounded && source.lane == ReplayLane.IMAGE && record.topic().equals(IMAGE)
                                    && body.path("event").hasNonNull("frame")) {
                                ((ObjectNode)body).put("_brokerCameraMs",record.timestamp());
                            }
                        }

                        if (record.topic().equals(REVISION)) {

                            if (waiting != null && "clip_finished".equals(body.path("kind").asText())

                                    && source.token.equals(body.path("token").asText()) && waiting.equals(body.path("clip").asText())

                                    && ackProbe.equals(body.path("probe").asText())) acknowledged.add(waiting);

                        } else {

                            long sequence = body.path("sequence").asLong(-1);

                            if (sequence < 0 || !body.hasNonNull(source.lane == ReplayLane.RADAR ? "radarPayload" : "event"))
                                throw new IOException("Invalid replay envelope");

                            if (sequence >= next && pending.putIfAbsent(sequence, body) != null)

                                throw new IOException("Duplicate replay sequence " + sequence + "; use a unique run ID");

                        }

                    }

                    if (records.isEmpty() || (source.lane != ReplayLane.LEGACY ? !pending.isEmpty() : pending.containsKey(next))) break;

                }

                if (pending.size() > 200000) throw new IOException("Replay reorder buffer exhausted at sequence " + next);

                if (waiting != null && acknowledged.contains(waiting)) {

                    waiting = null;

                    last = null;

                    completed++;

                    activity = now;

                    if (source.bounded && terminal) return InputStatus.END_OF_INPUT;

                }

                ready = nextReady();

            }

            if (ready != null) {

                long sequence = ready.path("sequence").asLong();
                next = sequence + 1;

                var payload = ready.path("event");
                boolean finalClip = ready.path("last_clip").asBoolean();
                if (source.lane == ReplayLane.RADAR) {
                    boolean end = ready.path("radar_end").asBoolean();
                    if (!end && source.radarLagMs>0 && ready.path("_brokerRadarMs").asLong()>0
                            && System.currentTimeMillis()-ready.path("_brokerRadarMs").asLong()>=source.radarLagMs) {
                        if (++staleRadar%100==1) org.slf4j.LoggerFactory.getLogger(ReplayReader.class).info("live_radar_expired run={} count={}",source.run,staleRadar);
                        return InputStatus.MORE_AVAILABLE;
                    }
                    String prefix = end ? FastLaneFusionFunction.RADAR_END_PREFIX
                            : ready.path("ordered_lane").asBoolean() ? FastLaneFusionFunction.RADAR_ORDERED_ARRIVAL_PREFIX
                            : FastLaneFusionFunction.RADAR_ARRIVAL_PREFIX;
                    String radar = ready.path("radarPayload").asText();
                    out.collect(Tuple3.of(source.scenario, source.run, prefix + radar));
                    if (end) {
                        completed++;
                        terminal = source.expected == 0 ? finalClip : completed >= source.expected;
                        if (source.bounded && terminal) return InputStatus.END_OF_INPUT;
                    }
                } else {
                    if (payload.path("frame") instanceof ObjectNode frame && frame.has("frame_ref"))
                        frame.set("frameRef", frame.remove("frame_ref"));
                    var event = JSON.treeToValue(payload, NavInputEvent.class);
                    if (!key.equals(key(event.scenarioId(), event.runId()))) throw new IOException("Replay payload key mismatch");
                    if (source.lane == ReplayLane.IMAGE && event.sweep() != null)
                        throw new IOException("Replay event published on wrong lane at " + sequence);
                    boolean orderedImage = source.lane == ReplayLane.IMAGE && ready.path("ordered_lane").asBoolean();
                    emit(out, event, finalClip, now, orderedImage,
                            orderedImage && ready.path("unique_image_times").asBoolean(),ready.path("_brokerCameraMs").asLong(-1));
                }
                return InputStatus.MORE_AVAILABLE;

            }

            if (waiting != null && source.timeouts.clipFinishExpired(now - waitStarted))

                throw new IOException("Timed out waiting for fusion to finish clip " + waiting);

            if (source.bounded && waiting == null && source.timeouts.idleExpired(now - activity, next == 0 && pending.isEmpty())) {

                if (source.lane != ReplayLane.LEGACY)
                    throw new IOException("Timed out waiting for explicit end of " + source.lane + " replay at " + next);
                if (!pending.isEmpty()) throw new IOException("Missing replay sequence " + next);

                if (last == null) {

                    if (next == 0) throw new IOException("No Kafka replay for " + key);

                    if (source.expected > completed) throw new IOException("Received " + completed + " clips, expected " + source.expected);

                    terminal = true;

                    return InputStatus.END_OF_INPUT;

                }

                emit(out, NavInputEvent.boundary(new ClipBoundaryEvent(source.scenario, source.run, last.clipId(),

                        last.eventTimeUs(), last.emittedAtUs(), ClipBoundaryEvent.Phase.END)), true, now);

                return InputStatus.MORE_AVAILABLE;

            }

            if (source.lane != ReplayLane.RADAR && now - tick >= TimeUnit.MILLISECONDS.toNanos(25)) {

                tick = now;

                // A restored END must be confirmed by the restored operator, even if Kafka has an older ack.

                String body = waiting != null && !ackProbe.isEmpty()

                        ? ReviewBridge.ACK_PROBE + JSON.writeValueAsString(Map.of("clip", waiting, "probe", ackProbe))

                        : ReviewBridge.TICK;

                out.collect(Tuple3.of(source.scenario, source.run, body));

            }

            return pause();

        }



        private void emit(ReaderOutput<Tuple3<String, String, String>> out, NavInputEvent event,
                          boolean finalClip, long now) throws IOException {
            emit(out, event, finalClip, now, false, false,-1);
        }

        private void emit(ReaderOutput<Tuple3<String, String, String>> out, NavInputEvent event,
                          boolean finalClip, long now, boolean orderedLane, boolean uniqueImageTimes,long captureMs) throws IOException {

            last = event;

            if (event.boundary() != null && event.boundary().phase() == ClipBoundaryEvent.Phase.END) {

                waiting = event.clipId();

                ackProbe = "";

                waitStarted = now;

                terminal = source.expected == 0 ? finalClip : completed + 1 >= source.expected;

            }

            cn.ship716.nav.fusion.PipelineTiming.image("image_source_output", event);
            var row=Tuple3.of(source.scenario, source.run,
                    FastLaneEnvelope.encode(JSON, new FastLaneEnvelope(nextSeq++, event, null, orderedLane, uniqueImageTimes)));
            if(captureMs>0)out.collect(row,captureMs);else out.collect(row);

        }

        private ObjectNode radarReplayEnvelope(String raw) throws IOException {
            // A radar sweep can contain hundreds of points. Read the small envelope fields
            // and preserve the event slice so only the consuming fusion task materializes it.
            var result = JSON.createObjectNode();
            try (var parser = JSON.createParser(raw)) {
                if (parser.nextToken() != com.fasterxml.jackson.core.JsonToken.START_OBJECT)
                    throw new IOException("Invalid radar replay envelope");
                while (parser.nextToken() == com.fasterxml.jackson.core.JsonToken.FIELD_NAME) {
                    String field = parser.currentName();
                    var token = parser.nextToken();
                    switch (field) {
                        case "sequence" -> result.put(field, parser.getValueAsLong(-1));
                        case "last_clip", "radar_end", "ordered_lane" -> result.put(field, parser.getValueAsBoolean());
                        case "event" -> {
                            if (token != com.fasterxml.jackson.core.JsonToken.START_OBJECT)
                                throw new IOException("Missing radar replay event object");
                            int start = Math.toIntExact(parser.currentTokenLocation().getCharOffset());
                            parser.skipChildren();
                            int end = Math.toIntExact(parser.currentLocation().getCharOffset());
                            result.put("radarPayload", raw.substring(start, end));
                        }
                        default -> parser.skipChildren();
                    }
                }
                if (parser.currentToken() != com.fasterxml.jackson.core.JsonToken.END_OBJECT || parser.nextToken() != null)
                    throw new IOException("Invalid radar replay envelope terminator");
            }
            return result;
        }

        private JsonNode nextReady() {
            if (waiting != null) return null;
            if (source.lane == ReplayLane.LEGACY) return pending.remove(next);
            // Per-topic Kafka order is causal; global sequence gaps belong to the other lane.
            var entry = pending.pollFirstEntry();
            return entry == null ? null : entry.getValue();
        }

        private InputStatus pause() {

            available = CompletableFuture.runAsync(() -> {}, CompletableFuture.delayedExecutor(source.lane == ReplayLane.RADAR ? 5 : 20, TimeUnit.MILLISECONDS));

            return InputStatus.NOTHING_AVAILABLE;

        }

    }



    static List<ObjectNode> entityEvents(String stream, JsonNode payload, String lastFrameRoot) {
        if (!payload.isObject() || !Set.of("tracks", "fast", "slow", "receipts").contains(stream)) return List.of();
        // Entity-frame projection uses only frame identity and observations. Large
        // point assessments and diagnostic radar arrays belong solely to the frame journal.
        var input = (ObjectNode) normalized("tracks".equals(stream) ? entityFrameFields(payload) : payload);
        if (!input.hasNonNull("scenarioId") || !input.hasNonNull("runId")) return List.of();
        var events = new ArrayList<ObjectNode>();
        if ("tracks".equals(stream)) {
            var roots = new TreeSet<String>();
            var members = new TreeSet<String>();
            for (var observation : input.path("tracks")) {
                var track = observation.path("track");
                String root = EntityProjection.text(track, "canonicalEntityId");
                String member = EntityProjection.text(track, "targetId");
                if (root == null || member == null) continue;
                roots.add(root);
                members.add(member);
                var event = entityEnvelope(input, "entity_track", root, entityVersion(track));
                event.set("track", track);
                if (observation.hasNonNull("snapshot")) {
                    event.set("snapshot", observation.get("snapshot"));
                    if (observation.hasNonNull("cluster")) event.set("cluster", observation.get("cluster"));
                }
                events.add(identifyEntityEvent(stream, event));
            }
            String frameRoot = roots.isEmpty() ? lastFrameRoot : roots.first();
            if (frameRoot != null) {
                var frame = entityEnvelope(input, "entity_frame", frameRoot, 0);
                frame.set("trackletIds", JSON.valueToTree(members));
                events.add(identifyEntityEvent(stream, frame));
            }
        } else if ("receipts".equals(stream)) {
            if (receiptPriority(input) != 2) return List.of();
            String root = null;
            for (var id : input.path("canonicalEntityIds")) {
                if (id.isTextual() && !id.asText().isBlank()) { root = id.asText(); break; }
            }
            if (root == null) return List.of();
            var event = entityEnvelope(input, "revision_receipt", root, input.path("afterVersions").path(root).asLong(0));
            event.set("revisionReceipt", input);
            events.add(identifyEntityEvent(stream, event));
        } else {
            String root = EntityProjection.text(input, "canonicalEntityId");
            if (root == null) root = EntityProjection.text(input.path("track"), "canonicalEntityId");
            if (root == null) root = EntityProjection.text(input.path("identityChange"), "survivorEntityId");
            if (root == null) return List.of();
            input.put("schemaVersion", 2).put("canonicalEntityId", root);
            if (!input.has("entityVersion")) input.put("entityVersion", entityVersion(input.path("track")));
            events.add(identifyEntityEvent(stream, input));
        }
        return events;
    }

    private static ObjectNode entityFrameFields(JsonNode payload) {
        var result = JSON.createObjectNode();
        for (String field : List.of("scenarioId", "runId", "clipId", "frameIndex", "eventTimeUs", "emittedAtUs",
                "scenario_id", "run_id", "clip_id", "frame_index", "event_time_us", "emitted_at_us", "tracks")) {
            if (payload.has(field)) result.set(field, payload.get(field));
        }
        return result;
    }

    private static ObjectNode entityEnvelope(JsonNode input, String type, String root, long version) {
        var event = JSON.createObjectNode().put("schemaVersion", 2).put("type", type)
                .put("canonicalEntityId", root).put("entityVersion", version);
        for (String name : List.of("scenarioId", "runId", "clipId", "frameIndex", "eventTimeUs", "emittedAtUs")) {
            if (input.has(name)) event.set(name, input.get(name));
        }
        return event;
    }

    private static ObjectNode identifyEntityEvent(String stream, ObjectNode event) {
        if (EntityProjection.text(event, "eventId") != null) return event;
        var identity = event.deepCopy();
        identity.remove("emittedAtUs");
        if (identity.get("revisionReceipt") instanceof ObjectNode receipt) receipt.remove("emittedAtUs");
        event.put("eventId", UUID.nameUUIDFromBytes((stream + "\n" + identity)
                .getBytes(java.nio.charset.StandardCharsets.UTF_8)).toString());
        return event;
    }

    static ObjectNode indexedRadarEnvelope(org.apache.kafka.clients.consumer.ConsumerRecord<String, String> record)
            throws IOException {
        var header = record.headers().lastHeader(RADAR_EVENT_OFFSET);
        if (header == null || header.value() == null || header.value().length != Integer.BYTES) return null;
        int offset = java.nio.ByteBuffer.wrap(header.value()).getInt();
        String raw = record.value();
        if (raw == null || offset <= RADAR_EVENT_FIELD.length() || offset >= raw.length() - 2) return null;
        int marker = offset - RADAR_EVENT_FIELD.length();
        if (!raw.startsWith(RADAR_EVENT_FIELD, marker) || raw.charAt(offset) != '{' || !raw.endsWith("}}")) return null;
        var metadata = JSON.readTree(raw.substring(0, marker) + "}");
        if (!(metadata instanceof ObjectNode envelope) || envelope.has("event")) return null;
        envelope.put("radarPayload", raw.substring(offset, raw.length() - 1));
        return envelope;
    }

    static final class ResultRouter extends ProcessFunction<Tuple2<String, String>, Tuple2<String, String>> {
        static final OutputTag<Tuple2<String, String>> ALERTS = new OutputTag<>("real-time-alerts") {};

        @Override public void processElement(Tuple2<String, String> row, Context context,
                                             Collector<Tuple2<String, String>> journal) {
            if ("fast".equals(row.f0) || "risk".equals(row.f0)) context.output(ALERTS, row);
            journal.collect(row);
        }
    }

    enum OutputLane { ALERT, JOURNAL, LIVE_JOURNAL, REVIEW }

    record OutputSink(String bootstrap, String scenario, String run, String output, OutputLane lane,
                              String entityTopic, Long runJournalFloor) implements Sink<Tuple2<String, String>> {

        @Override public SinkWriter<Tuple2<String, String>> createWriter(WriterInitContext ctx) throws IOException {
            var outbox = lane == OutputLane.JOURNAL ? new KafkaCommitOutbox(bootstrap, scenario, run, runJournalFloor) : null;
            return new SinkWriter<>() {

                final org.apache.kafka.clients.producer.KafkaProducer<String, String> producer =
                        producer(bootstrap, lane == OutputLane.ALERT ? "none" : "lz4");
                {
                    if (lane == OutputLane.ALERT) producer.partitionsFor(FAST);
                }

                final Map<String, BufferedWriter> files = new HashMap<>();

                final ArrayDeque<Future<?>> inflight = new ArrayDeque<>();
                final cn.ship716.nav.fusion.FrameJournalCodec.Decoder frameJournal =
                        new cn.ship716.nav.fusion.FrameJournalCodec.Decoder(JSON);
                String lastFrameRoot;

                @Override public void write(Tuple2<String, String> row, Context context) throws IOException, InterruptedException {

                    String stream = switch (row.f0) {
                        case "updates" -> "slow";
                        case "risk" -> "fast";
                        case cn.ship716.nav.fusion.FrameJournalCodec.STREAM -> "tracks";
                        default -> row.f0;
                    };

                    var encodedFrame = cn.ship716.nav.fusion.FrameJournalCodec.STREAM.equals(row.f0)
                            ? frameJournal.unpack(row.f1) : null;
                    JsonNode payload = encodedFrame == null ? JSON.readTree(row.f1) : encodedFrame.metadata();
                    String wireBody = encodedFrame == null ? null : encodedFrame.journal();

                    if (lane == OutputLane.REVIEW) {

                        var answer = JSON.treeToValue(payload, NavigationReviewAgent.Answer.class);

                        if (!scenario.equals(answer.scenarioId()) || !run.equals(answer.runId())) throw new IOException("FA answer key mismatch");

                        payload = answer.review();

                        var submission = new RevisionTransport.Submission(answer.attemptId(), answer.command(), payload.toString());

                        if (!payload.path("authority_checked").asBoolean()) {
                            await(producer.send(new ProducerRecord<>(REVISION, key(scenario, run), JSON.writeValueAsString(submission))));
                            if ("phase2_shadow_v1".equals(payload.path("policy").asText())) return;
                        } else {
                            var observation = new ProducerRecord<>(SLOW, key(scenario, run), microsecondFields(payload.deepCopy()).toString());
                            observation.headers().add("journal", stream.getBytes(java.nio.charset.StandardCharsets.UTF_8));
                            await(producer.send(observation));
                        }

                    } else if (payload.hasNonNull("commit")) {
                        if (outbox == null) throw new IOException("Authoritative commit must be routed to the fusion journal");
                        flush(false);
                        var records = new ArrayList<ProducerRecord<String, String>>();
                        var authoritative = new ProducerRecord<>(SLOW, key(scenario, run),
                                microsecondFields(payload.deepCopy()).toString());
                        authoritative.headers().add("journal", stream.getBytes(java.nio.charset.StandardCharsets.UTF_8));
                        records.add(authoritative);
                        if (entityTopic != null) {
                            for (var event : entityEvents(stream, payload, lastFrameRoot)) {
                                String root = event.path("canonicalEntityId").asText();
                                records.add(new ProducerRecord<>(entityTopic, entityPartitionKey(scenario, run, root),
                                        microsecondFields(event).toString()));
                            }
                        }
                        if (!outbox.deliver(payload, records)) return;
                    } else {

                        if (lane == OutputLane.ALERT && payload.path("alert_timing") instanceof ObjectNode timing) {
                            timing.put("sink_submit_wall_us", System.currentTimeMillis() * 1_000L);
                        }
                        // The slow topic also carries evaluator journals, distinguished by a Kafka header.

                        var entities = entityTopic == null ? List.<ObjectNode>of() : entityEvents(stream, payload, lastFrameRoot);
                        if (lane == OutputLane.ALERT || !"fast".equals(stream)) {
                            if (wireBody == null) wireBody = microsecondFields(payload).toString();
                            var message = new ProducerRecord<>(stream.equals("fast") ? FAST : SLOW, key(scenario, run), wireBody);

                            message.headers().add("journal", stream.getBytes(java.nio.charset.StandardCharsets.UTF_8));

                            if ("fast".equals(stream) && payload.has("alert_timing")) {
                                var alert = payload.path("alert");
                                inflight.add(producer.send(message, (metadata, failure) -> {
                                    if (failure == null) {
                                        org.slf4j.LoggerFactory.getLogger(ClusterNavigationJob.class).info(
                                                "alert_kafka_ack run={} episode={} version={} partition={} offset={} ack_wall_us={}",
                                                run, alert.path("alertId").asText(), alert.path("version").asLong(),
                                                metadata.partition(), metadata.offset(), System.currentTimeMillis() * 1_000L);
                                    }
                                }));
                            } else inflight.add(producer.send(message));

                            if (inflight.size() >= 32) await(inflight.remove());
                        }
                        if (entityTopic != null) {
                            for (var event : entities) {
                                if (!scenario.equals(event.path("scenarioId").asText()) || !run.equals(event.path("runId").asText()))
                                    throw new IOException("Entity event key mismatch");
                                String root = event.path("canonicalEntityId").asText();
                                if ("entity_frame".equals(event.path("type").asText())) lastFrameRoot = root;
                                inflight.add(producer.send(new ProducerRecord<>(entityTopic, entityPartitionKey(scenario, run, root),
                                        microsecondFields(event).toString())));
                                if (inflight.size() >= 32) await(inflight.remove());
                            }
                        }

                    }

                    if (output != null && (lane == OutputLane.ALERT || lane == OutputLane.REVIEW || !"fast".equals(stream))) {

                        var writer = files.get(stream);

                        if (writer == null) {

                            var dir = Files.createDirectories(Path.of(output));

                            writer = Files.newBufferedWriter(dir.resolve(stream + ".jsonl"), StandardOpenOption.CREATE, StandardOpenOption.APPEND);

                            files.put(stream, writer);

                        }

                        writer.write(wireBody == null ? microsecondFields(payload).toString() : wireBody);

                        writer.newLine();

                    }

                }

                @Override public void flush(boolean end) throws IOException, InterruptedException {

                    while (!inflight.isEmpty()) await(inflight.remove());

                    for (var file : files.values()) file.flush();

                }

                private void await(Future<?> result) throws IOException, InterruptedException {

                    try { result.get(); } catch (ExecutionException e) { throw new IOException("Kafka send failed", e.getCause()); }

                }

                @Override public void close() throws Exception {

                    try { flush(true); } finally {

                        try { for (var file : files.values()) file.close(); }

                        finally {
                            try { if (outbox != null) outbox.close(); }
                            finally { producer.close(Duration.ofSeconds(5)); }
                        }

                    }

                }

            };

        }

    }

}



