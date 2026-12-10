package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.*;
import cn.ship716.nav.replay.*;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.Test;

import java.io.BufferedWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;

import static org.junit.Assert.*;

public class ObservationReplayTest {
    @Test public void replayLocalClipWhenConfigured() throws Exception {
        String clipPath = System.getProperty("observation.replay.clip");
        String destination = System.getProperty("observation.replay.out");
        if (clipPath == null && destination == null) return;
        assertNotNull(clipPath);
        assertNotNull(destination);
        Path clip = Path.of(clipPath);
        Path out = Files.createDirectories(Path.of(destination));
        var detections = new HashMap<Integer, List<DetectionBox>>();
        try (var lines = Files.lines(clip.resolve("det/det.txt"))) {
            lines.filter(line -> !line.isBlank()).forEach(line -> {
                var row = line.split(",");
                double x = Double.parseDouble(row[2]), y = Double.parseDouble(row[3]);
                double w = Double.parseDouble(row[4]), h = Double.parseDouble(row[5]);
                if (w > 0 && h > 0) detections.computeIfAbsent(Integer.parseInt(row[0]), key -> new ArrayList<>())
                        .add(new DetectionBox(x, y, x + w, y + h, 1.0, 0, "boat"));
            });
        }
        String scenario = "local_usvtrack", run = "coverage_offline", clipId = clip.getFileName().toString();
        var inputs = new UsvTrackClipReader().read(clip, null, scenario, run, FaultInjectionConfig.none());
        var engine = new FusionEngine(new FusionConfig(), scenario, run, clipId, 0);
        var json = new ObjectMapper();
        var counts = new TreeMap<String, Integer>();
        try (var tracks = Files.newBufferedWriter(out.resolve("tracks.jsonl"));
             var fast = Files.newBufferedWriter(out.resolve("fast.jsonl"));
             var slow = Files.newBufferedWriter(out.resolve("slow.jsonl"));
             var anomalies = Files.newBufferedWriter(out.resolve("anomalies.jsonl"))) {
            var outputs = new FusionEngine.Outputs() {
                private void write(BufferedWriter writer, Object value) throws Exception {
                    writer.write(json.writeValueAsString(value));
                    writer.newLine();
                }
                public void tracks(FrameTracks frame) throws Exception {
                    counts.merge("frames", 1, Integer::sum);
                    for (var row : frame.tracks()) {
                        var snapshot = row.snapshot();
                        assertNotNull(snapshot);
                        assertEquals(frame.eventTimeUs(), snapshot.snapshotTimeUs());
                        assertEquals(snapshot.coverage().vision().usable(), snapshot.measuredBox() != null);
                        if (snapshot.predictedBox() != null) assertTrue(snapshot.predictedBox().validAt(frame.eventTimeUs()));
                        String mode = (snapshot.coverage().vision().usable() ? "V" : "-")
                                + (snapshot.coverage().radar().usable() ? "R" : "-");
                        counts.merge(mode, 1, Integer::sum);
                    }
                    write(tracks, frame);
                }
                public void urgent(FastSinkEvent event) throws Exception { write(fast, event); }
                public void update(SlowSinkEvent event) throws Exception { write(slow, event); }
                public void anomaly(AnomalyEvent event) throws Exception { write(anomalies, event); }
            };
            for (var input : inputs) {
                if (input.boundary() != null) continue;
                var frame = input.frame();
                var detection = frame == null ? null : new DetectionResult(scenario, run, frame.eventTimeUs(),
                        frame.emittedAtUs(), detections.getOrDefault(frame.frameIndex(), List.of()),
                        0, "cached", "usvtrack-det-file");
                engine.accept(input, detection, outputs);
            }
            engine.finish(inputs.get(inputs.size() - 1).emittedAtUs(), outputs);
        }
        assertEquals(inputs.stream().filter(input -> input.frame() != null).count(), (long) counts.get("frames"));
        assertTrue(counts.toString(), counts.getOrDefault("VR", 0) > 0);
        assertTrue(counts.toString(), counts.getOrDefault("--", 0) > 0);
        Files.writeString(out.resolve("coverage-counts.json"), json.writeValueAsString(counts));
    }
}