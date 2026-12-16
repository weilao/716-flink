package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.*;
import cn.ship716.nav.replay.NavInputEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/** No annotation identities enter this driver, even in the oracle-box control. */
public final class LiveMultiShipReplay implements FusionEngine.Outputs {
    private static final ObjectMapper JSON = new ObjectMapper();
    private FrameTracks latest;
    private int reviews;

    public static void main(String[] args) throws Exception {
        new LiveMultiShipReplay().run(args[0], Path.of(args[1]).toRealPath(), Path.of(args[2]),
                Path.of(args[3]), !args[4].equals("legacy"));
    }

    private void run(String clip, Path media, Path input, Path output, boolean live) throws Exception {
        var cfg = new FusionConfig();
        if (live) {
            cfg.liveIdentityTracking = true;
            cfg.liveIdentityMediaRoot = media.toString();
            cfg.trackletCoastUs = 800_000;
            if (Boolean.getBoolean("live.test.visualChecks")) {
                cfg.liveVisualChecks = true;
                cfg.liveIdentityWaitUs = 2_000_000;
                cfg.relinkReviewLeaseUs = 8_000_000;
                cfg.minWaterlineBottomRatio = .36;
                cfg.liveRejectLargeCornerBoxes = cfg.liveConfirmedAlertsOnly = true;
                cfg.alertRaiseConsecutiveSweeps = 2;
                cfg.visionHoldMaxUs = 4_000_000;
                cfg.visionFreshUs = cfg.trackletCoastUs = 900_000;
                cfg.admissionMinDurationUs = 250_000;
            }
            cfg.historyHorizonUs = cfg.relinkBaseUs = cfg.relinkHardCapUs = cfg.maxOcclusionGapUs =
                    Long.getLong("live.test.memory", 30_000_000L);
        }
        cfg.pairingWindowUs = cfg.outOfOrderUs = 0;
        cfg.validate();
        FusionEngine engine = null;
        try (var source = Files.newBufferedReader(input); var sink = Files.newBufferedWriter(output)) {
            String line;
            while ((line = source.readLine()) != null) {
                var row = JSON.readTree(line);
                int index = row.required("frame").asInt();
                long us = row.required("timeUs").asLong();
                if (engine == null) engine = new FusionEngine(cfg, "USVTrack", "multi", clip, us - 1);
                if (row.path("restore").asBoolean()) {
                    var buffer = new java.io.ByteArrayOutputStream();
                    try (var checkpoint = new java.io.ObjectOutputStream(buffer)) { checkpoint.writeObject(engine); }
                    try (var restored = new java.io.ObjectInputStream(new java.io.ByteArrayInputStream(buffer.toByteArray()))) {
                        engine = (FusionEngine) restored.readObject();
                    }
                    engine.beginDetectorRecovery();
                }
                if (row.path("dropped").asBoolean()) {
                    // Test accounting only. No observation, prediction or state update for a dropped row.
                    var gap=JSON.createObjectNode().put("frame",index).put("timeUs",us)
                            .put("measured",false).put("dropped",true);
                    gap.putArray("objects");
                    sink.write(gap.toString());
                    sink.newLine();
                    continue;
                }
                boolean measured = row.required("measured").asBoolean();
                var boxes = new ArrayList<DetectionBox>();
                for (var b : row.required("boxes"))
                    boxes.add(new DetectionBox(b.get(0).asDouble(), b.get(1).asDouble(),
                            b.get(2).asDouble(), b.get(3).asDouble(), b.get(4).asDouble(), 0, "boat"));
                if (!measured && !boxes.isEmpty()) throw new IllegalArgumentException("Unexpected coast measurement");
                String ref = measured ? media.resolve(row.required("digest").asText()+".jpg").toAbsolutePath().toString()
                                      : "skipped-" + index + ".jpg";
                if (measured && live && (!Path.of(ref).getParent().equals(Path.of(cfg.liveIdentityMediaRoot))
                        || !Path.of(ref).getFileName().toString().matches("[0-9a-f]{64}[.]jpg")
                        || Files.isSymbolicLink(Path.of(ref)) || !Files.isReadable(Path.of(ref))))
                    throw new AssertionError("Live hull media unavailable at " + index);
                var frame = new ImageFrameEvent("USVTrack", "multi", clip, us, us, ref, index);
                latest = null;
                engine.accept(NavInputEvent.image(frame, false), new DetectionResult("USVTrack", "multi",
                        us, us, boxes, 0, measured ? "ok" : "skipped",
                        measured ? (row.path("bridge").asBoolean() ? "live-bridge-onnx" : "live-sampled-onnx")
                                 : "live-coast"), this);
                engine.onIdle(this);
                if (latest == null || latest.frameIndex() != index || latest.eventTimeUs() != us)
                    throw new AssertionError("Missing or reordered output for " + index);
                var record = JSON.createObjectNode().put("frame", index).put("timeUs", us)
                        .put("measured", measured).put("relinkNominations", reviews);
                var objects = record.putArray("objects");
                for (var obs : latest.tracks()) {
                    var s = obs.snapshot();
                    var b = s.measuredBox() != null ? s.measuredBox() : s.predictedBox();
                    if (b == null || !b.validAt(us)) continue;
                    var t = obs.track();
                    var item = objects.addObject().put("measured", b.measured()).put("track", t.targetId())
                            .put("entity", t.canonicalEntityId()).put("number", t.operatorNumber());
                    var box = b.box();
                    item.set("box", JSON.valueToTree(List.of(box.x1(), box.y1(), box.x2(), box.y2())));
                }
                sink.write(record.toString());
                sink.newLine();
            }
        }
    }

    @Override public void tracks(FrameTracks frame) {
        if (latest != null) throw new AssertionError("Duplicate frame");
        latest = frame;
    }
    @Override public void relinkReview(AnomalyEvent event) { reviews++; }
    @Override public void urgent(FastSinkEvent event) {}
    @Override public void anomaly(AnomalyEvent event) {}
    @Override public void update(SlowSinkEvent event) {}
}
