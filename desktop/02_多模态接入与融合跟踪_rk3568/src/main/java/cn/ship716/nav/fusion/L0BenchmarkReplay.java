package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.AnomalyEvent;
import cn.ship716.nav.contract.DetectionBox;
import cn.ship716.nav.contract.DetectionResult;
import cn.ship716.nav.contract.FastSinkEvent;
import cn.ship716.nav.contract.FusionConfig;
import cn.ship716.nav.contract.SlowSinkEvent;
import cn.ship716.nav.replay.FaultInjectionConfig;
import cn.ship716.nav.replay.NavInputEvent;
import cn.ship716.nav.replay.UsvTrackClipReader;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.JsonSerializer;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializerProvider;
import com.fasterxml.jackson.databind.module.SimpleModule;
import java.io.IOException;
import com.fasterxml.jackson.databind.SerializationFeature;
import java.io.BufferedWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Offline adapter. Only cached detections enter the production fusion engine. */
public final class L0BenchmarkReplay {
    private static final String RUN = "phase0-l0";
    private static final ObjectMapper JSON = new ObjectMapper()
            .enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)
            .registerModule(new SimpleModule().addSerializer(Set.class, new JsonSerializer<Set>() {
                @Override
                public void serialize(Set value, JsonGenerator generator, SerializerProvider provider) throws IOException {
                    var sorted = new ArrayList<>(value);
                    sorted.sort(Comparator.comparing(Object::toString));
                    provider.defaultSerializeValue(sorted, generator);
                }
            }));
    private static final Comparator<NavInputEvent> ARRIVAL_ORDER = Comparator
            .comparingLong(NavInputEvent::emittedAtUs).thenComparingLong(NavInputEvent::eventTimeUs)
            .thenComparing(event -> event.sweep() == null);

    private record Entry(String stream, Object value) {}
    private record Timing(String input, int frames, long coreNs) {}

    private static final class Collector implements FusionEngine.Outputs {
        final List<Entry> entries = new ArrayList<>();
        final Map<Long, Long> sweepArrivals = new HashMap<>();
        int lastFrame;
        long lastFrameTime = Long.MIN_VALUE;
        int duplicateSweeps;
        long arrival;

        public void tracks(FrameTracks frame) {
            if (frame.frameIndex() != lastFrame + 1 || frame.eventTimeUs() <= lastFrameTime
                    || frame.eventTimeUs() > frame.emittedAtUs() || frame.emittedAtUs() > arrival) {
                throw new IllegalStateException("Noncausal or missing frame: " + frame.frameIndex());
            }
            if (frame.radarSweepTimeUs() != null && sweepArrivals.getOrDefault(
                    frame.radarSweepTimeUs(), Long.MAX_VALUE) > frame.emittedAtUs()) {
                throw new IllegalStateException("Sweep was not visible at frame close");
            }
            lastFrame = frame.frameIndex();
            lastFrameTime = frame.eventTimeUs();
            entries.add(new Entry("frame", frame));
        }

        public void urgent(FastSinkEvent alert) { entries.add(new Entry("urgent", alert)); }
        public void provisionalRisk(FastSinkEvent alert) { urgent(alert); }
        public void anomaly(AnomalyEvent anomaly) { entries.add(new Entry("anomaly", anomaly)); }
        public void update(SlowSinkEvent update) { entries.add(new Entry("update", update)); }

        void flush(BufferedWriter writer) throws Exception {
            for (Entry entry : entries) write(writer, entry);
            entries.clear();
        }
    }

    private L0BenchmarkReplay() {}

    public static void main(String[] args) throws Exception {
        if (args.length != 3) throw new IllegalArgumentException("Usage: dataset-root adapters.tsv output-directory");
        Path dataset = Path.of(args[0]).toAbsolutePath().normalize();
        Path output = Files.createDirectories(Path.of(args[2]));
        var config = new FusionConfig().validate();
        Files.writeString(output.resolve("fusion-config.json"), JSON.writerWithDefaultPrettyPrinter().writeValueAsString(config));
        for (String line : Files.readAllLines(Path.of(args[1]))) {
            String[] row = line.split("\t", -1);
            if (row.length != 5 || !row[0].matches("(train|test)-[0-9]+")) {
                throw new IllegalArgumentException("Invalid run-list row: " + line);
            }
            Path clip = dataset.resolve(row[3]).normalize();
            if (!clip.startsWith(dataset)) throw new IllegalArgumentException("Clip outside dataset");
            Path out = Files.createDirectories(output.resolve(row[0]));
            int frames = Integer.parseInt(row[4]);
            var inputs = new UsvTrackClipReader().read(clip, row[2], row[1], RUN, FaultInjectionConfig.none());
            replay(inputs, readDetections(clip.resolve("det/det.txt"), frames), config, frames, out);
            System.out.printf("%s %d frames%n", row[0], frames);
        }
    }

    static void replay(List<NavInputEvent> inputs, Map<Integer, List<DetectionBox>> detections,
                       FusionConfig config, int expectedFrames, Path output) throws Exception {
        var start = inputs.get(0);
        var end = inputs.get(inputs.size() - 1);
        if (start.boundary() == null || end.boundary() == null) throw new IllegalArgumentException("Expected clip boundaries");
        var engine = new FusionEngine(config, start.scenarioId(), start.runId(), start.clipId(), start.eventTimeUs());
        var collector = new Collector();
        NavInputEvent previous = null;
        try (var log = Files.newBufferedWriter(output.resolve("events.jsonl"));
             var timing = Files.newBufferedWriter(output.resolve("timing.jsonl"))) {
            for (var input : inputs.subList(1, inputs.size() - 1)) {
                if (previous != null && ARRIVAL_ORDER.compare(previous, input) > 0) {
                    throw new IllegalArgumentException("Out-of-order arrival stream");
                }
                previous = input;
                collector.arrival = input.emittedAtUs();
                var frame = input.frame();
                if (input.sweep() != null && collector.sweepArrivals.putIfAbsent(
                        input.sweep().eventTimeUs(), input.emittedAtUs()) != null) {
                    collector.duplicateSweeps++;
                    write(log, new Entry("duplicate_sweep", input.sweep().eventTimeUs()));
                    continue;
                }
                var detection = frame == null ? null : new DetectionResult(start.scenarioId(), start.runId(),
                        frame.eventTimeUs(), frame.emittedAtUs(), detections.getOrDefault(frame.frameIndex(), List.of()),
                        0, "cached", "usvtrack-det-file");
                int before = collector.lastFrame;
                long began = System.nanoTime();
                engine.accept(input, detection, collector);
                long elapsed = System.nanoTime() - began;
                collector.flush(log);
                write(timing, new Timing(frame == null ? "radar" : "image", collector.lastFrame - before, elapsed));
            }
            collector.arrival = end.emittedAtUs();
            int before = collector.lastFrame;
            long began = System.nanoTime();
            engine.finish(end.emittedAtUs(), collector);
            long elapsed = System.nanoTime() - began;
            collector.flush(log);
            write(timing, new Timing("finish", collector.lastFrame - before, elapsed));
            if (collector.lastFrame != expectedFrames) throw new IllegalStateException("Frame count mismatch");
            write(log, new Entry("complete", Map.of("frames", collector.lastFrame,
                    "sweeps", collector.sweepArrivals.size(), "duplicateSweeps", collector.duplicateSweeps)));
        }
    }

    private static Map<Integer, List<DetectionBox>> readDetections(Path file, int frames) throws Exception {
        Map<Integer, List<DetectionBox>> result = new HashMap<>();
        try (var reader = Files.newBufferedReader(file)) {
            for (String line; (line = reader.readLine()) != null;) {
                if (line.isBlank()) continue;
                String[] row = line.split(",", -1);
                int frame = Integer.parseInt(row[0]);
                double x = Double.parseDouble(row[2]), y = Double.parseDouble(row[3]);
                double w = Double.parseDouble(row[4]), h = Double.parseDouble(row[5]);
                if (frame < 1 || frame > frames || !Double.isFinite(x + y + w + h) || w <= 0 || h <= 0) {
                    throw new IllegalArgumentException("Invalid detection: " + line);
                }
                double confidence = row.length > 6 ? Double.parseDouble(row[6]) : -1;
                if (confidence == -1) confidence = 1;
                if (!(confidence >= 0 && confidence <= 1)) throw new IllegalArgumentException("Invalid confidence: " + line);
                result.computeIfAbsent(frame, ignored -> new ArrayList<>())
                        .add(new DetectionBox(x, y, x + w, y + h, confidence, 0, "boat"));
            }
        }
        return result;
    }

    private static void write(BufferedWriter writer, Object value) throws Exception {
        writer.write(JSON.writeValueAsString(value));
        writer.newLine();
    }
}
