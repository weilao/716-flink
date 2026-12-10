package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.FusionConfig;
import cn.ship716.nav.replay.ClipBoundaryEvent;
import cn.ship716.nav.replay.FaultInjectionConfig;
import cn.ship716.nav.replay.NavInputEvent;
import cn.ship716.nav.replay.UsvTrackClipReader;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

public final class FastLaneJob {
    private static final Set<String> OPTIONS = Set.of("clip", "scenario", "run-id", "detect-url", "out-dir",
            "config", "faults", "max-frames", "start-frame", "raw-jpeg");

    private FastLaneJob() {}

    public static void main(String[] args) throws Exception {
        Map<String, String> options = parse(args);
        Path clip = Path.of(required(options, "clip"));
        String scenario = required(options, "scenario"), run = required(options, "run-id");
        String url = required(options, "detect-url");
        String output = Path.of(required(options, "out-dir")).toAbsolutePath().toString();
        FusionConfig config = options.containsKey("config")
                ? FusionConfig.fromJson(Files.readString(Path.of(options.get("config")))) : new FusionConfig();
        FaultInjectionConfig faults = options.containsKey("faults")
                ? FaultInjectionConfig.fromJson(Path.of(options.get("faults"))) : FaultInjectionConfig.none();
        int start = Integer.parseInt(options.getOrDefault("start-frame", "1"));
        int limit = Integer.parseInt(options.getOrDefault("max-frames", Integer.toString(Integer.MAX_VALUE)));
        if (start < 1 || limit < 1) throw new IllegalArgumentException("Frame bounds must be positive");
        var events = select(new UsvTrackClipReader().read(clip, null, scenario, run, faults), start, limit, config.pairingWindowUs);
        var json = new ObjectMapper();
        List<Tuple3<String, String, String>> payloads = new ArrayList<>(events.size());
        for (var event : events) payloads.add(Tuple3.of(scenario, run, json.writeValueAsString(event)));

        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setRuntimeMode(RuntimeExecutionMode.STREAMING);
        env.setParallelism(1);
        env.<Tuple3<String, String, String>>fromData(payloads, Types.<Tuple3<String, String, String>>TUPLE(Types.STRING, Types.STRING, Types.STRING))
                .keyBy(row -> Tuple2.of(row.f0, row.f1), Types.<Tuple2<String, String>>TUPLE(Types.STRING, Types.STRING))
                .process(new FastLaneFusionFunction(config, url, options.containsKey("raw-jpeg")),
                        Types.<Tuple2<String, String>>TUPLE(Types.STRING, Types.STRING))
                .sinkTo(new JsonlSink(output));
        var result = env.execute("FastLaneJob " + scenario + "/" + run);
        System.out.printf("FastLaneJob completed: job=%s Flink=%s runtimeMs=%d%n", result.getJobID(),
                org.apache.flink.runtime.util.EnvironmentInformation.getVersion(), result.getNetRuntime());
    }

    public static List<NavInputEvent> select(List<NavInputEvent> events, int start, int count, long window) {
        var frames = events.stream().filter(e -> e.frame() != null).toList();
        if (start > frames.size()) throw new IllegalArgumentException("Start frame exceeds clip length");
        int end = (int) Math.min(frames.size(), (long) start - 1 + count);
        if (start == 1 && end == frames.size()) return events;
        long first = frames.get(start - 1).eventTimeUs() - window;
        long last = frames.get(end - 1).eventTimeUs() + window;
        var header = events.get(0).boundary();
        var selected = new ArrayList<NavInputEvent>();
        selected.add(NavInputEvent.boundary(new ClipBoundaryEvent(header.scenarioId(), header.runId(),
                header.clipId(), first, first, ClipBoundaryEvent.Phase.START)));
        long lastArrival = last;
        for (var event : events) {
            if ((event.frame() != null && event.frame().frameIndex() >= start && event.frame().frameIndex() <= end)
                    || (event.sweep() != null && event.eventTimeUs() >= first && event.eventTimeUs() <= last)) {
                selected.add(event);
                lastArrival = Math.max(lastArrival, event.emittedAtUs());
            }
        }
        selected.add(NavInputEvent.boundary(new ClipBoundaryEvent(header.scenarioId(), header.runId(),
                header.clipId(), last, lastArrival, ClipBoundaryEvent.Phase.END)));
        return selected;
    }

    private static Map<String, String> parse(String[] args) {
        var options = new HashMap<String, String>();
        for (int i = 0; i < args.length; i++) {
            String option = args[i];
            if (!option.startsWith("--") || !OPTIONS.contains(option.substring(2))) {
                throw new IllegalArgumentException("Unknown option " + option);
            }
            String key = option.substring(2);
            String value = "true";
            if (!key.equals("raw-jpeg")) {
                if (++i == args.length || args[i].startsWith("--")) throw new IllegalArgumentException("Missing value for " + option);
                value = args[i];
            }
            if (options.putIfAbsent(key, value) != null) throw new IllegalArgumentException("Duplicate option " + option);
        }
        return options;
    }

    private static String required(Map<String, String> options, String key) {
        String value = options.get(key);
        if (value == null || value.isBlank()) throw new IllegalArgumentException("Required option --" + key);
        return value;
    }

    private record JsonlSink(String directory) implements Sink<Tuple2<String, String>> {
        @Override
        public SinkWriter<Tuple2<String, String>> createWriter(WriterInitContext context) throws IOException {
            Path path = Files.createDirectories(Path.of(directory));
            Map<String, BufferedWriter> writers = new HashMap<>();
            try {
                for (String stream : List.of("fast", "tracks", "anomalies", "updates")) {
                    writers.put(stream, Files.newBufferedWriter(path.resolve(stream + ".jsonl")));
                }
            } catch (IOException e) {
                for (BufferedWriter writer : writers.values()) {
                    try { writer.close(); } catch (IOException error) { e.addSuppressed(error); }
                }
                throw e;
            }
            return new SinkWriter<>() {
                public void write(Tuple2<String, String> row, Context context) throws IOException {
                    var writer = writers.get(row.f0);
                    writer.write(row.f1);
                    writer.write('\n');
                }
                public void flush(boolean endOfInput) throws IOException {
                    for (var writer : writers.values()) writer.flush();
                }
                public void close() throws IOException {
                    IOException failure = null;
                    for (var writer : writers.values()) {
                        try { writer.close(); }
                        catch (IOException e) {
                            if (failure == null) failure = e;
                            else failure.addSuppressed(e);
                        }
                    }
                    if (failure != null) throw failure;
                }
            };
        }
    }
}
