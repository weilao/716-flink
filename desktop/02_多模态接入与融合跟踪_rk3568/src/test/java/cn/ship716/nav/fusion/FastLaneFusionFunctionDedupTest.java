package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.*;
import cn.ship716.nav.replay.*;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.api.common.state.OperatorStateStore;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.junit.Test;
import java.lang.reflect.Proxy;
import java.util.*;

import static org.junit.Assert.*;

public class FastLaneFusionFunctionDedupTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String SCENARIO = "scenario", RUN = "run", CLIP = "clip";

    @Test public void watermarkLateAnonymousRadarRemainsAuditedWithoutConsumingFaAdmission() throws Exception {
        var config = new FusionConfig();
        config.pairingWindowUs = 0;
        config.outOfOrderUs = 0;
        config.idleUs = 5_000_000;
        var bridge = new Bridge();
        var function = new FastLaneFusionFunction(config, "http://127.0.0.1:1", false, bridge, true, false);
        try (var h = new Harness(function)) {
            var firstRadar = new RadarSweepEvent(SCENARIO, RUN, CLIP, 2_000_000, 2_000_000, List.of());
            h.send(JSON.writeValueAsString(NavInputEvent.radar(firstRadar)));
            var frame = new ImageFrameEvent(SCENARIO, RUN, CLIP, 2_000_000, 2_000_000, "frame.jpg", 0);
            var detection = new DetectionResult(SCENARIO, RUN, 2_000_000, 2_000_000, List.of(), 0, "ok", "fixture");
            h.send(FastLaneEnvelope.encode(JSON, new FastLaneEnvelope(0,
                    NavInputEvent.image(frame, false), detection)));
            var staleSweep = new RadarSweepEvent(SCENARIO, RUN, CLIP, 1_000_000, 1_000_000, List.of());
            h.send(JSON.writeValueAsString(NavInputEvent.radar(staleSweep)));
            var late = h.rows.stream().filter(row -> "anomalies".equals(row.f0))
                    .map(row -> parseJson(row.f1)).filter(row -> "LATE_RADAR".equals(row.path("type").asText()))
                    .findFirst().orElseThrow();
            assertTrue(late.path("detail").asText().contains("late_reason=event_time_watermark"));
            assertTrue(h.side.isEmpty());
            assertFalse(h.rows.stream().anyMatch(row -> "reviews".equals(row.f0)));
        }
    }
    @Test public void normalReviewDispatchAndDrainUseSideOutputAndReceiptButNeverReviewsJournal() throws Exception {
        var bridge = new Bridge();
        try (var h = new Harness(bridge)) {
            h.lateSweep();
            assertEquals(List.of("LATE_RADAR"), h.sideKinds());
            assertEquals(List.of("anomalies"), h.journals());
            var request = JSON.readTree(JSON.readTree(h.side.get(0).f2).path("body").asText());
            String attempt = request.path("attemptId").asText();
            var command = new RevisionCommand(SCENARIO, RUN, "no-track", 0, 1, "SUPPLEMENT_CLOSE", "ref", CLIP,
                    request.path("reviewId").asText(), null, null);
            bridge.results.add("{}");
            bridge.submissions.add(new RevisionTransport.Submission(attempt, command, "{\"status\":\"conservative\"}"));
            bridge.submissions.add(new RevisionTransport.Submission("without-command", null, "{\"status\":\"conservative\"}"));
            h.send(ReviewBridge.TICK);
            h.send(ReviewBridge.TICK);
            assertEquals(List.of("LATE_RADAR", "RESULT", "RECEIPT"), h.sideKinds());
            assertEquals(List.of("anomalies", "receipts"), h.journals());
            assertEquals(command.commandId(), JSON.readTree(h.rows.get(1).f1).path("commandId").asText());
            assertEquals(List.of("without-command"), bridge.completed);
        }
    }

    @Test public void onlyLocalAdmissionRejectionWritesReviewsAndReplayKeepsItsIdentity() throws Exception {
        var bridge = new Bridge();
        bridge.allow = false;
        String first;
        try (var h = new Harness(bridge)) {
            h.lateSweep();
            h.send(ReviewBridge.TICK);
            assertTrue(h.side.isEmpty());
            assertEquals(List.of("anomalies", "reviews"), h.journals());
            first = h.rows.get(1).f1;
            var refused = JSON.readTree(first);
            assertEquals("slow_lane_full", refused.path("reason").asText());
            assertEquals("conservative", refused.path("status").asText());
            assertFalse(refused.path("attemptId").asText().isEmpty());
        }
        try (var replay = new Harness(bridge)) {
            replay.lateSweep();
            assertEquals(JSON.readTree(first), JSON.readTree(replay.rows.get(1).f1));
        }
    }

    @Test public void refusedRelinkAdmissionIsRetriedAfterCapacityReturns() throws Exception {
        var bridge = new Bridge();
        bridge.allow = false;
        try (var h = new Harness(bridge)) {
            confirmRadarTrack(h);
            var track = latestTracks(h).path("tracks").get(0).path("track");
            String target = track.path("targetId").asText();
            long time = track.path("lastVisionUs").asLong() - 200_000;
            var anomaly = new AnomalyEvent(SCENARIO, RUN, target, time, AnomalyEvent.Type.OCCLUSION_RELINK,
                    "relink admission fixture", CLIP, null, null, null, null, null);
            String reviewId = "relink-admission-fixture";
            var pendingType = Class.forName("cn.ship716.nav.fusion.FastLaneFusionFunction$Pending");
            var constructor = pendingType.getDeclaredConstructors()[0];
            constructor.setAccessible(true);
            var pendingReview = constructor.newInstance(anomaly, reviewId, time + 1_000_000, 0L, null, 0L);
            var pendingField = FastLaneFusionFunction.class.getDeclaredField("pending");
            pendingField.setAccessible(true);
            var pendingByRun = (Map<Tuple2<String, String>, Map<String, Object>>) pendingField.get(h.function);
            pendingByRun.get(Tuple2.of(SCENARIO, RUN)).put(reviewId, pendingReview);

            h.send(ReviewBridge.TICK);

            assertTrue(h.sideKinds().isEmpty());
            assertTrue(pendingByRun.get(Tuple2.of(SCENARIO, RUN)).containsKey(reviewId));
            bridge.allow = true;
            h.send(ReviewBridge.TICK);
            assertEquals(List.of("OCCLUSION_RELINK"), h.sideKinds());
        }
    }

    @Test public void noCommandReviewAnswerRemovesPendingRelinkBeforeClipDrain() throws Exception {
        var bridge = new Bridge();
        try (var h = new Harness(bridge)) {
            confirmRadarTrack(h);
            var track = latestTracks(h).path("tracks").get(0).path("track");
            String target = track.path("targetId").asText();
            long time = track.path("lastVisionUs").asLong() - 200_000;
            var anomaly = new AnomalyEvent(SCENARIO, RUN, target, time, AnomalyEvent.Type.OCCLUSION_RELINK,
                    "relink completion fixture", CLIP, null, null, null, null, null);
            String reviewId = "relink-completion-fixture";
            String attemptId = reviewId + "-" + time;
            var pendingType = Class.forName("cn.ship716.nav.fusion.FastLaneFusionFunction$Pending");
            var constructor = pendingType.getDeclaredConstructors()[0];
            constructor.setAccessible(true);
            var pendingReview = constructor.newInstance(anomaly, reviewId, time + 1_000_000, 1L, null, 0L);
            var pendingField = FastLaneFusionFunction.class.getDeclaredField("pending");
            pendingField.setAccessible(true);
            var pendingByRun = (Map<Tuple2<String, String>, Map<String, Object>>) pendingField.get(h.function);
            pendingByRun.get(Tuple2.of(SCENARIO, RUN)).put(reviewId, pendingReview);
            var review = JSON.createObjectNode().put("policy", "test");
            var answer = JSON.createObjectNode().put("attemptId", attemptId).put("scenarioId", SCENARIO)
                    .put("runId", RUN).putNull("command").set("review", review);
            bridge.results.add(JSON.writeValueAsString(answer));

            h.send(ReviewBridge.TICK);

            assertTrue(pendingByRun.get(Tuple2.of(SCENARIO, RUN)).isEmpty());
            assertEquals(List.of("RESULT"), h.sideKinds());
        }
    }

    @Test public void missingLaterMeasurementsDoNotDeferReviewUntilClipEnd() throws Exception {
        var bridge = new Bridge();
        try (var h = new Harness(bridge)) {
            confirmRadarTrack(h);
            sendFrame(h, 8, 1_000_000, null);
            sendFrame(h, 10, 1_100_000, null);
            var track = latestTracks(h).path("tracks").get(0).path("track");
            String target = track.path("targetId").asText();
            long time = 800_000; // The last actual detection, including frames buffered by the aligner.
            var anomaly = new AnomalyEvent(SCENARIO, RUN, target, time, AnomalyEvent.Type.OCCLUSION_RELINK,
                    "relink without subsequent observations", CLIP, null, null, null, null, null);
            var pendingType = Class.forName("cn.ship716.nav.fusion.FastLaneFusionFunction$Pending");
            var constructor = pendingType.getDeclaredConstructors()[0];
            constructor.setAccessible(true);
            var pendingField = FastLaneFusionFunction.class.getDeclaredField("pending");
            pendingField.setAccessible(true);
            var pendingByRun = (Map<Tuple2<String, String>, Map<String, Object>>) pendingField.get(h.function);
            pendingByRun.get(Tuple2.of(SCENARIO, RUN)).put("gap-review",
                    constructor.newInstance(anomaly, "gap-review", time + 2_000_000, 0L, null, 0L));
            h.send(ReviewBridge.TICK);
            assertFalse(h.sideKinds().contains("OCCLUSION_RELINK"));
            for (int step = 1; step <= 4; step++)
                sendFrame(h, 12 + 2L * (step - 1), 1_100_000 + 200_000L * step, null);
            h.send(ReviewBridge.TICK);
            assertTrue(h.sideKinds().contains("OCCLUSION_RELINK"));
            var request = h.side.stream().map(row -> parseJson(row.f2))
                    .filter(row -> "OCCLUSION_RELINK".equals(row.path("kind").asText())).findFirst().orElseThrow();
            var body = parseJson(request.path("body").asText());
            assertEquals(time, body.path("submissionBinding").path("lastVisionUs").asLong());
        }
    }

    @Test public void fastLaneFunctionRoundTripsWithSerializableBridgeAndRuns() throws Exception {
        var bridge = new Bridge();
        bridge.allow = false;
        var restored = FusionEngineContinuityTest.copy(function(bridge));
        try (var h = new Harness(restored)) {
            h.lateSweep();
            assertEquals(List.of("anomalies", "reviews"), h.journals());
        }
    }

    @Test public void settledAppliedAndRejectedCommandsAreNotReevaluatedAfterRestore() throws Exception {
        var checkpoint = new HashMap<String, List<?>>();
        var initialBridge = new Bridge();
        var config = new FusionConfig();
        config.outOfOrderUs = config.pairingWindowUs = 0;
        config.maxCoastFrames = 2;
        RevisionCommand rejected, applied;
        List<RevisionReceipt> originals;
        try (var h = new Harness(new FastLaneFusionFunction(config, "http://127.0.0.1:1", false, initialBridge), checkpoint, true)) {
            var field = FastLaneFusionFunction.class.getDeclaredField("engines");
            field.setAccessible(true);
            var engine = (FusionEngine) ((Map<?, ?>) field.get(h.function)).get(Tuple2.of(SCENARIO, RUN));
            var frames = new ArrayList<FrameTracks>();
            var anomalies = new ArrayList<AnomalyEvent>();
            var outputs = new FusionEngine.Outputs() {
                public void tracks(FrameTracks frame) { frames.add(frame); }
                public void anomaly(AnomalyEvent anomaly) { anomalies.add(anomaly); }
                public void relinkReview(AnomalyEvent anomaly) { anomalies.add(anomaly); }
                public void urgent(FastSinkEvent event) {}
                public void update(SlowSinkEvent event) {}
            };
            feed(engine, outputs, 200_000, List.of(new DetectionBox(0, 0, 200, 100, .99, 0, "ship")));
            feed(engine, outputs, 400_000, List.of(new DetectionBox(0, 0, 200, 100, .99, 0, "ship")));
            feed(engine, outputs, 600_000, List.of(new DetectionBox(0, 0, 200, 100, .99, 0, "ship")));
            feed(engine, outputs, 800_000, List.of(new DetectionBox(0, 0, 200, 100, .99, 0, "ship")));
            var original = frames.get(frames.size() - 1).tracks().get(0).track();
            rejected = new RevisionCommand(SCENARIO, RUN, original.targetId(), original.revision(), 600_000,
                    "ALERT_NOTE_MISSING", "fixture", CLIP, "reject", null, null);
            h.submit(initialBridge, rejected);
            for (int i = 4; i <= 6; i++) feed(engine, outputs, i * 200_000L, List.of());
            assertEquals("alert_no_longer_active", engine.submit(rejected, outputs).reason()); // A re-evaluation would change the reason.
            for (int i = 7; i <= 10; i++) feed(engine, outputs, i * 200_000L,
                    List.of(new DetectionBox(160, 0, 360, 100, .99, 0, "ship")));
            var current = frames.get(frames.size() - 1).tracks().get(0).track();
            applied = trustCommand("apply", "apply", current.targetId(), current.canonicalEntityId(), 2_000_000, .95);
            h.submit(initialBridge, applied);
            originals = h.receipts();
            assertEquals(List.of("rejected", "applied"), originals.stream().map(RevisionReceipt::status).toList());
            assertEquals("alert_no_longer_active", originals.get(0).reason());
            assertEquals("apply", originals.get(1).revisionId());
            h.snapshot();
        }
        var replayBridge = new Bridge();
        try (var h = new Harness(new FastLaneFusionFunction(config, "http://127.0.0.1:1", false, replayBridge), checkpoint, false)) {
            h.submit(replayBridge, rejected);
            h.submit(replayBridge, applied);
            assertEquals(List.of("receipts", "receipts"), h.journals());
            assertEquals(originals.get(0), h.receipts().get(0));
            var duplicate = h.receipts().get(1);
            assertEquals(applied.commandId(), duplicate.commandId());
            assertEquals("duplicate", duplicate.status());
            assertEquals(originals.get(1).reason(), duplicate.reason());
            assertEquals(List.of("RECEIPT", "RECEIPT"), h.sideKinds());
            var feedback = JSON.readTree(JSON.readTree(h.side.get(0).f2).path("body").asText());
            assertEquals(originals.get(0), JSON.treeToValue(feedback.path("receipt"), RevisionReceipt.class));
            h.snapshot();
        }
        try (var h = new Harness(new FastLaneFusionFunction(config, "http://127.0.0.1:1", false, null), checkpoint, false)) {
            assertFalse(h.function.applyRevisionCommand(rejected, h.collector));
            assertTrue(h.function.applyRevisionCommand(applied, h.collector));
            assertEquals(originals.get(0), h.receipts().get(0));
            assertEquals(originals.get(1).reason(), h.receipts().get(1).reason());
        }
    }

    @Test public void externalAppliedReceiptAfterCheckpointSyncsEngineWithoutDuplicateAppliedOrTargetNotLive() throws Exception {
        var checkpoint = new HashMap<String, List<?>>();
        var config = fixtureConfig();
        try (var h = new Harness(new FastLaneFusionFunction(config, "http://127.0.0.1:1", false, new Bridge()), checkpoint, true)) {
            confirmRadarTrack(h);
            h.snapshot();
        }
        var fixture = relinkFixture(config);
        var replayBridge = new Bridge();
        replayBridge.committedReceipts.add(fixture.receipt);
        try (var h = new Harness(new FastLaneFusionFunction(config, "http://127.0.0.1:1", false, replayBridge), checkpoint, false)) {
            replayBridge.submissions.add(submission(fixture.command));
            h.send(ReviewBridge.TICK);
            assertTrue(h.receipts().isEmpty());
            sendFrame(h, 8, 1_000_000, box(0, 0, 200, 100));
            var beforeDuplicate = h.receipts();
            assertEquals(1, beforeDuplicate.size());
            assertReceipt(beforeDuplicate.get(0), "duplicate", "checkpoint_replay");
            assertFalse(beforeDuplicate.stream().anyMatch(r -> "applied".equals(r.status()) || "target_not_live".equals(r.reason())));
            replayBridge.submissions.add(submission(fixture.command));
            h.send(ReviewBridge.TICK);
            assertEquals(2, h.receipts().size());
            assertReceipt(h.receipts().get(1), "duplicate", "checkpoint_replay");
            sendFrame(h, 10, 1_200_000, box(0, 0, 200, 100));
            var latest = latestTracks(h);
            assertEquals(latest.toString(), fixture.originalCanonicalId,
                    latest.path("tracks").get(0).path("track").path("canonicalTrackId").asText());
            assertTrue(latest.path("tracks").get(0).path("track").path("entityVersion").asLong() > 0);
        }
    }

    @Test public void postCheckpointRevisionWithoutExternalReceiptIsDeferredUntilTargetFrameAndCommittedOnce() throws Exception {
        var checkpoint = new HashMap<String, List<?>>();
        var config = fixtureConfig();
        try (var h = new Harness(new FastLaneFusionFunction(config, "http://127.0.0.1:1", false, new Bridge()), checkpoint, true)) {
            confirmRadarTrack(h);
            h.snapshot();
        }
        var fixture = relinkFixture(config);
        var bridge = new Bridge();
        try (var h = new Harness(new FastLaneFusionFunction(config, "http://127.0.0.1:1", false, bridge), checkpoint, false)) {
            bridge.submissions.add(submission(fixture.command));
            h.send(ReviewBridge.TICK);
            assertTrue(h.receipts().isEmpty());
            sendFrame(h, 8, 1_000_000, box(0, 0, 200, 100));
            assertEquals("Unexpected receipts: " + h.receipts(), 1, h.receipts().stream().filter(r -> "applied".equals(r.status())).count());
            assertEquals(0, h.receipts().stream().filter(r -> "rejected".equals(r.status())).count());
            bridge.submissions.add(submission(fixture.command));
            h.send(ReviewBridge.TICK);
            assertEquals(1, h.receipts().stream().filter(r -> "applied".equals(r.status())).count());
            assertEquals("Receipts: " + h.receipts(), 1,
                    h.receipts().stream().filter(r -> "duplicate".equals(r.status())).count());
        }
    }

    @Test public void externalRejectedReceiptAfterCheckpointPreservesOriginalReasonAcrossEarlyReplay() throws Exception {
        var checkpoint = new HashMap<String, List<?>>();
        var config = fixtureConfig();
        try (var h = new Harness(new FastLaneFusionFunction(config, "http://127.0.0.1:1", false, new Bridge()), checkpoint, true)) {
            sendFrame(h, 0, 200_000, box(0, 0, 200, 100));
            h.snapshot();
        }
        var command = new RevisionCommand(SCENARIO, RUN, "track/1", 0, 400_000, "ALERT_NOTE_MISSING", "fixture", CLIP, "early-rejected", null, null);
        var bridge = new Bridge();
        bridge.committedReceipts.add(new RevisionReceipt(SCENARIO, RUN, CLIP, command.commandId(), command.targetId(), 400_000,
                400_000, "rejected", "evidence_restored", null));
        try (var h = new Harness(new FastLaneFusionFunction(config, "http://127.0.0.1:1", false, bridge), checkpoint, false)) {
            bridge.submissions.add(submission(command));
            h.send(ReviewBridge.TICK);
            assertTrue(h.receipts().isEmpty());
            sendFrame(h, 2, 400_000, box(0, 0, 200, 100));
            assertEquals(1, h.receipts().size());
            assertReceipt(h.receipts().get(0), "rejected", "evidence_restored");
            assertFalse(h.receipts().stream().anyMatch(r -> "target_not_live".equals(r.reason())));
        }
    }

    private static FusionConfig fixtureConfig() {
        var config = new FusionConfig();
        config.outOfOrderUs = config.pairingWindowUs = 0;
        config.maxCoastFrames = 2;
        return config;
    }

    private static DetectionBox box(double x1, double y1, double x2, double y2) {
        return new DetectionBox(x1, y1, x2, y2, .99, 0, "ship");
    }

    private static RevisionTransport.Submission submission(RevisionCommand command) {
        return new RevisionTransport.Submission("attempt-" + command.commandId(), command, "{}");
    }

    private static long replayFrames(Harness h, long seq) throws Exception {
        for (long time : List.of(400_000L, 600_000L, 800_000L, 1_000_000L)) {
            sendFrame(h, seq, time, time == 1_000_000L ? box(160, 0, 360, 100) : null);
            seq += 2;
        }
        return seq;
    }

    private static void sendFrame(Harness h, long seq, long time, DetectionBox detection) throws Exception {
        var radar = new RadarSweepEvent(SCENARIO, RUN, CLIP, time, time, List.of());
        var radarInput = new NavInputEvent(null, radar, null, false);
        h.send(FastLaneEnvelope.encode(JSON, new FastLaneEnvelope(seq, radarInput, null)));
        var image = new ImageFrameEvent(SCENARIO, RUN, CLIP, time, time, "test.jpg");
        var imageInput = new NavInputEvent(image, null, null, false);
        var result = detection == null ? new DetectionResult(SCENARIO, RUN, time, time, List.of(), 0, "ok", "fixture")
                : new DetectionResult(SCENARIO, RUN, time, time, List.of(detection), 0, "ok", "fixture");
        h.send(FastLaneEnvelope.encode(JSON, new FastLaneEnvelope(seq + 1, imageInput, result)));
    }

    private static JsonNode latestTracks(Harness h) throws Exception {
        for (int i = h.rows.size() - 1; i >= 0; i--) if ("tracks".equals(h.rows.get(i).f0)) return JSON.readTree(h.rows.get(i).f1);
        throw new AssertionError("No tracks output");
    }

    private static void assertReceipt(RevisionReceipt receipt, String status, String reason) {
        assertEquals(status, receipt.status());
        assertEquals(reason, receipt.reason());
    }

    private record RelinkFixture(RevisionCommand command, RevisionReceipt receipt, String originalCanonicalId) {}

    private static RelinkFixture relinkFixture(FusionConfig config) throws Exception {
        var bridge = new Bridge();
        try (var h = new Harness(new FastLaneFusionFunction(config, "http://127.0.0.1:1", false, bridge))) {
            confirmRadarTrack(h);
            var originalRows = h.rows.stream().filter(row -> "tracks".equals(row.f0)).toList();
            var original = JSON.readTree(originalRows.get(originalRows.size() - 1).f1).path("tracks").get(0).path("track");
            sendFrame(h, 8, 1_000_000, box(0, 0, 200, 100));
            var command = trustCommand("external-trust", "external-trust", original.path("targetId").asText(),
                    original.path("canonicalEntityId").asText(), 1_000_000, .7);
            h.submit(bridge, command);
            var receipt = h.receipts().stream().filter(row -> command.commandId().equals(row.commandId()))
                    .findFirst().orElseThrow();
            return new RelinkFixture(command, receipt, original.path("canonicalTrackId").asText());
        }
    }

    @Test public void restoreAcceptsBothLegacyAppliedReceiptKeyFormats() throws Exception {
        var checkpoint = new HashMap<String, List<?>>();
        var rejectedRaw = new RevisionReceipt(SCENARIO, RUN, CLIP, "raw", "no-track", 0, 0,
                "rejected", "evidence_restored", null);
        var rejectedArray = new RevisionReceipt(SCENARIO, RUN, CLIP, "array", "no-track", 0, 0,
                "rejected", "evidence_restored", null);
        checkpoint.put("applied-receipts-v1", List.of(JSON.writeValueAsString(rejectedRaw), "scenario|run|raw",
                "[\"scenario\",\"run\",\"array\"]", JSON.writeValueAsString(rejectedArray), "time:123"));
        try (var h = new Harness(function(new Bridge()), checkpoint, false)) {
            for (String id : List.of("raw", "array")) {
                var command = new RevisionCommand(SCENARIO, RUN, "no-track", 0, 1, "RELINK", "ref", CLIP, id, null, null);
                assertTrue(h.function.applyRevisionCommand(command, h.collector));
            }
            assertEquals(List.of("raw", "array"), h.receipts().stream().map(RevisionReceipt::commandId).toList());
            assertTrue(h.receipts().stream().allMatch(r -> "duplicate".equals(r.status())
                    && "checkpoint_replay".equals(r.reason()) && r.emittedAtUs() == 123));
        }
    }

    private static void feed(FusionEngine engine, FusionEngine.Outputs outputs, long time, List<DetectionBox> boxes) throws Exception {
        var radar = new RadarSweepEvent(SCENARIO, RUN, CLIP, time, time, List.of());
        engine.accept(new NavInputEvent(null, radar, null, false), null, outputs);
        var frame = new ImageFrameEvent(SCENARIO, RUN, CLIP, time, time, "test.jpg");
        engine.accept(new NavInputEvent(frame, null, null, false),
                new DetectionResult(SCENARIO, RUN, time, time, boxes, 0, "ok", "fixture"), outputs);
    }

    private static FastLaneFusionFunction function(Bridge bridge) {
        return new FastLaneFusionFunction(new FusionConfig(), "http://127.0.0.1:1", false, bridge);
    }

    private static final class Harness implements AutoCloseable {
        final FastLaneFusionFunction function;
        final List<Tuple3<String, String, String>> side = new ArrayList<>();
        final List<Tuple2<String, String>> rows = new ArrayList<>();
        final FastLaneFusionFunction.Context context;
        String currentRun = RUN;
        String currentClip = CLIP;
        final Collector<Tuple2<String, String>> collector = new Collector<>() {
            public void collect(Tuple2<String, String> row) { rows.add(row); }
            public void close() {}
        };

        Harness(Bridge bridge) throws Exception { this(function(bridge)); }
        Harness(FastLaneFusionFunction function) throws Exception { this(function, new HashMap<>(), true); }
        Harness(FastLaneFusionFunction function, Map<String, List<?>> state, boolean startClip) throws Exception {
            this.function = function;
            var store = (OperatorStateStore) Proxy.newProxyInstance(OperatorStateStore.class.getClassLoader(),
                    new Class<?>[]{OperatorStateStore.class}, (proxy, method, args) -> {
                String name = ((org.apache.flink.api.common.state.ListStateDescriptor<?>) args[0]).getName();
                return Proxy.newProxyInstance(ListState.class.getClassLoader(), new Class<?>[]{ListState.class},
                        (p, m, a) -> switch (m.getName()) {
                            case "get" -> state.getOrDefault(name, List.of());
                            case "update" -> { state.put(name, List.copyOf((List<?>) a[0])); yield null; }
                            default -> throw new UnsupportedOperationException(m.getName());
                        });
            });
            function.initializeState(stub(FunctionInitializationContext.class,
                    Map.of("getOperatorStateStore", store, "isRestored", !state.isEmpty())));
            function.open(null);
            context = function.new Context() {
                @Override public Long timestamp() { return null; }
                @Override public org.apache.flink.streaming.api.TimerService timerService() { throw new UnsupportedOperationException(); }
                @Override public Tuple2<String, String> getCurrentKey() { return Tuple2.of(SCENARIO, currentRun); }
                @Override public <X> void output(OutputTag<X> tag, X value) {
                    assertSame(FastLaneFusionFunction.REVIEWS, tag);
                    @SuppressWarnings("unchecked") var review = (Tuple3<String, String, String>) value;
                    side.add(review);
                }
            };
            if (startClip) boundary(CLIP, 0, ClipBoundaryEvent.Phase.START);
        }
        void boundary(String clip, long time, ClipBoundaryEvent.Phase phase) throws Exception {
            var event = new ClipBoundaryEvent(SCENARIO, currentRun, clip, time, time, phase);
            send(JSON.writeValueAsString(new NavInputEvent(null, null, event, false)));
            currentClip = clip;
        }
        void snapshot() throws Exception { function.snapshotState(stub(FunctionSnapshotContext.class, Map.of())); }
        void submit(Bridge bridge, RevisionCommand command) throws Exception {
            assertTrue(bridge.offerRevision(submission(command)));
            send(ReviewBridge.TICK);
        }
        List<RevisionReceipt> receipts() throws Exception {
            var result = new ArrayList<RevisionReceipt>();
            for (var row : rows) if ("receipts".equals(row.f0)) result.add(JSON.readValue(row.f1, RevisionReceipt.class));
            return result;
        }
        void lateSweep() throws Exception {
            var late = new RadarSweepEvent(SCENARIO, RUN, CLIP, 1, 6_000_001, List.of());
            send(JSON.writeValueAsString(new NavInputEvent(null, late, null, false)));
        }
        void send(String payload) throws Exception { function.processElement(Tuple3.of(SCENARIO, currentRun, payload), context, collector); }
        List<String> journals() { return rows.stream().map(row -> row.f0).toList(); }
        List<String> sideKinds() throws Exception {
            var kinds = new ArrayList<String>();
            for (var row : side) kinds.add(JSON.readTree(row.f2).path("kind").asText());
            return kinds;
        }
        @Override public void close() throws Exception { function.close(); }
    }

    private static <T> T stub(Class<T> type, Map<String, ?> returns) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, (proxy, method, args) -> {
            if (returns.containsKey(method.getName())) return returns.get(method.getName());
            throw new UnsupportedOperationException(method.getName());
        }));
    }

    private static class Bridge implements ReviewBridge {
        final Queue<String> results = new ArrayDeque<>();
        final Queue<Submission> submissions = new ArrayDeque<>();
        final List<String> completed = new ArrayList<>();
        final List<RevisionReceipt> committedReceipts = new ArrayList<>();
        boolean allow = true;
        public boolean admit(String scenario, String run, String attemptId) { return allow; }
        public void complete(String scenario, String run, String attemptId) { completed.add(attemptId); }
        public boolean hasOutstanding(String scenario, String run) { return false; }
        public String pollReviewResult(String scenario, String run) { return results.poll(); }
        public boolean offerRevision(Submission submission) { return submissions.offer(submission); }
        public Submission pollRevision(String scenario, String run) { return submissions.poll(); }
        @Override public List<RevisionReceipt> loadCommittedReceipts() { return List.copyOf(committedReceipts); }
        public void clipFinished(String scenario, String run, String clip) {}
    }

    private static final class KeyedBridge extends Bridge {
        private final Map<Tuple2<String, String>, Queue<Submission>> pending = new HashMap<>();

        @Override public boolean offerRevision(Submission submission) {
            var command = submission.command();
            return pending.computeIfAbsent(Tuple2.of(command.scenarioId(), command.runId()),
                    key -> new ArrayDeque<>()).offer(submission);
        }

        @Override public Submission pollRevision(String scenario, String run) {
            var queue = pending.get(Tuple2.of(scenario, run));
            return queue == null ? null : queue.poll();
        }
    }

    @Test public void waitingCommandConvergesAfterCheckpointRestoreAndReplaysIdempotently() throws Exception {
        var config = fixtureConfig();
        var checkpoint = new HashMap<String, List<?>>();
        var bridge = new Bridge();
        RevisionCommand command;
        try (var h = new Harness(new FastLaneFusionFunction(config, "http://127.0.0.1:1", false, bridge), checkpoint, true)) {
            for (long t : List.of(200_000L, 400_000L, 600_000L, 800_000L)) sendFrame(h, t / 100_000L - 2, t, box(0, 0, 200, 100));
            var latest = latestTracks(h).path("tracks").get(0).path("track");
            assertNotNull(latest);
            String entity = latest.path("canonicalEntityId").asText();
            assertFalse(entity.isEmpty());
            String track2 = CLIP + "/track/2";
            String secondEntity = EntityIdentity.isolationKey(SCENARIO, RUN) + "/entity/2";
            command = new RevisionCommand(SCENARIO, RUN, track2, 0, 800_000, "MERGE_ENTITY", null, CLIP,
                    "wait-merge-checkpoint", entity, null, null, null, "wait-merge-checkpoint",
                    new RevisionCommand.RevisionScope("MERGE_ENTITY", List.of(entity, secondEntity), List.of(), null, null),
                    null, null, .95, Map.of(), JSON.valueToTree(Map.of("survivorEntityId", entity, "sourceEntityId", secondEntity)), List.of(), "test", null);
            h.submit(bridge, command);
            assertEquals("waiting", h.receipts().get(0).status());
            assertFalse(h.receipts().stream().anyMatch(r -> "applied".equals(r.status())));
            h.snapshot();
        }
        var restoredBridge = new Bridge();
        try (var h = new Harness(new FastLaneFusionFunction(config, "http://127.0.0.1:1", false, restoredBridge), checkpoint, false)) {
            for (long t : List.of(1_000_000L, 1_200_000L, 1_400_000L, 1_600_000L)) {
                var points = new ArrayList<>(radarPoints(t, 15.0, 100));
                points.addAll(radarPoints(t, 16.0, 500));
                sendDualFrame(h, t / 100_000L - 2, t, List.of(box(0, 0, 200, 100), box(400, 0, 600, 100)), points);
            }
            var rejected = h.receipts().stream().filter(r -> "rejected".equals(r.status())
                    && "wait-merge-checkpoint".equals(r.revisionId())).toList();
            assertEquals(1, rejected.size());
            assertEquals("cannot_link", rejected.get(0).reason());
            var tracks = latestTracks(h).path("tracks");
            assertTrue(tracks.size() >= 2);
            assertNotEquals(tracks.get(0).path("track").path("canonicalEntityId").asText(),
                    tracks.get(1).path("track").path("canonicalEntityId").asText());
            h.submit(restoredBridge, command);
            assertReceipt(h.receipts().get(h.receipts().size() - 1), "rejected", "cannot_link");
        }
    }

    @Test public void explicitRevisionIdReplaysSamePayloadAndRejectsConflictingPayload() throws Exception {
        var bridge = new Bridge();
        try (var h = new Harness(new FastLaneFusionFunction(fixtureConfig(), "http://127.0.0.1:1", false, bridge))) {
            for (long t : List.of(200_000L, 400_000L, 600_000L, 800_000L)) sendFrame(h, t / 100_000L - 2, t, box(0, 0, 200, 100));
            var track = latestTracks(h).path("tracks").get(0).path("track");
            String tid = track.path("targetId").asText(), ent = track.path("canonicalEntityId").asText();
            var a = trustCommand("explicit-trust-rev", "trust-a", tid, ent, 800_000, .2);
            h.submit(bridge, a);
            assertEquals("applied", h.receipts().get(0).status());
            h.submit(bridge, trustCommand("explicit-trust-rev", "trust-b", tid, ent, 800_000, .2));
            assertEquals("duplicate", h.receipts().get(1).status());
            h.submit(bridge, trustCommand("explicit-trust-rev", "trust-c", tid, ent, 800_000, .8));
            assertEquals("rejected", h.receipts().get(2).status());
            assertEquals("revision_id_conflict", h.receipts().get(2).reason());
        }
    }

    @Test public void futureSubmissionPersistsAcrossCheckpointRestoreAndExecutesOnTargetTime() throws Exception {
        var config = fixtureConfig(); var checkpoint = new HashMap<String, List<?>>(); var bridge = new Bridge();
        RevisionCommand command;
        try (var h = new Harness(new FastLaneFusionFunction(config, "http://127.0.0.1:1", false, bridge), checkpoint, true)) {
            for (long t : List.of(200_000L, 400_000L, 600_000L, 800_000L)) sendFrame(h, t / 100_000L - 2, t, box(0, 0, 200, 100));
            var tr = latestTracks(h).path("tracks").get(0).path("track");
            command = trustCommand("future-persist-rev", "future-command", tr.path("targetId").asText(), tr.path("canonicalEntityId").asText(), 1_200_000, .2);
            h.submit(bridge, command); assertTrue(h.receipts().isEmpty()); h.snapshot();
        }
        var restored = new Bridge();
        try (var h = new Harness(new FastLaneFusionFunction(config, "http://127.0.0.1:1", false, restored), checkpoint, false)) {
            sendFrame(h, 8, 1_000_000, box(0, 0, 200, 100));
            assertTrue(h.receipts().stream().noneMatch(r -> "future-persist-rev".equals(r.revisionId())));
            sendFrame(h, 10, 1_200_000, box(0, 0, 200, 100));
            assertTrue(h.receipts().stream().anyMatch(r -> "future-persist-rev".equals(r.revisionId()) && "applied".equals(r.status())));
        }
    }

    @Test public void externalAppliedConvergesWhenDependencyMissingAndRunsIsolateWhileClipsContinue() throws Exception {
        var config = fixtureConfig();
        var keyedBridge = new KeyedBridge();
        var continuityCheckpoint = new HashMap<String, List<?>>();
        var activeClipCheckpoint = new HashMap<String, List<?>>();
        var historicalKey = new EvidenceRingBuffer.ClipKey(SCENARIO, "run-cont", "clip-1");
        List<EvidenceRingBuffer.Evidence> historicalEvidence;
        JsonNode expectedNextFrame;
        RevisionCommand continuityCommand;
        RevisionReceipt continuityReceipt;
        try (var h = new Harness(new FastLaneFusionFunction(config, "http://127.0.0.1:1", false, keyedBridge),
                activeClipCheckpoint, false)) {
            var entities = new HashSet<String>();
            for (String run : List.of("run-a", "run-b")) {
                h.currentRun = run;
                h.boundary(CLIP, 0, ClipBoundaryEvent.Phase.START);
                confirmRadarTrack(h);
                var frame = latestTracks(h);
                assertEquals(run, frame.path("runId").asText());
                assertEquals(800_000L, frame.path("eventTimeUs").asLong());
                var track = frame.path("tracks").get(0).path("track");
                String entity = track.path("canonicalEntityId").asText();
                assertTrue(entity.startsWith(EntityIdentity.isolationKey(SCENARIO, run) + "/entity/"));
                assertTrue(entities.add(entity));
                h.submit(keyedBridge, trustCommand(h, "isolated-shared-rev", track));
            }
            var isolatedReceipts = h.receipts();
            assertEquals(List.of("run-a", "run-b"), isolatedReceipts.stream().map(RevisionReceipt::runId).toList());
            for (var receipt : isolatedReceipts) {
                assertEquals("isolated-shared-rev", receipt.revisionId());
                assertEquals("applied", receipt.status());
                assertEquals(1, receipt.canonicalEntityIds().size());
                assertTrue(receipt.canonicalEntityIds().get(0).startsWith(
                        EntityIdentity.isolationKey(SCENARIO, receipt.runId()) + "/entity/"));
            }

            h.currentRun = "run-cont";
            h.boundary("clip-1", 0, ClipBoundaryEvent.Phase.START);
            confirmRadarTrack(h);
            var track = latestTracks(h).path("tracks").get(0).path("track");
            String entCont = track.path("canonicalEntityId").asText();
            assertTrue(entCont.startsWith(EntityIdentity.isolationKey(SCENARIO, h.currentRun) + "/entity/"));
            var command = trustCommand(h, "cont-rev-1", track);
            h.submit(keyedBridge, command);
            var applied = h.receipts().get(2);
            assertEquals("run-cont", applied.runId());
            assertEquals("clip-1", applied.clipId());
            assertEquals("cont-rev-1", applied.revisionId());
            assertEquals("applied", applied.status());
            h.snapshot();
            continuityCheckpoint.putAll(activeClipCheckpoint);
            startNextClip(h);
            var continued = latestTracks(h);
            assertEquals("run-cont", continued.path("runId").asText());
            assertEquals("clip-2", continued.path("clipId").asText());
            assertEquals(1_200_000L, continued.path("eventTimeUs").asLong());
            assertEquals(entCont, continued.path("tracks").get(0).path("track").path("canonicalEntityId").asText());
            h.submit(keyedBridge, command);
            var receipts = h.receipts();
            assertEquals(4, receipts.size());
            var duplicate = receipts.get(3);
            assertEquals("run-cont", duplicate.runId());
            assertEquals("cont-rev-1", duplicate.revisionId());
            assertReceipt(duplicate, "duplicate", applied.reason());
            continuityCommand = command;
            continuityReceipt = applied;
            historicalEvidence = EvidenceRingBuffer.nodeCache().read(historicalKey, null, 1_200_000);
            assertFalse(historicalEvidence.isEmpty());
            assertTrue(historicalEvidence.stream().anyMatch(e -> entCont.equals(e.track().canonicalEntityId())
                    && e.cluster() != null && e.bbox() != null && e.activeRedAlert()));
            h.snapshot();
            sendRadarFrame(h, 10, 1_400_000, box(0, 0, 200, 100), 15.0, 100);
            expectedNextFrame = latestTracks(h);
        }
        assertTrue(EvidenceRingBuffer.nodeCache().read(historicalKey, null, 1_200_000).isEmpty());
        try (var restored = new Harness(new FastLaneFusionFunction(config, "http://127.0.0.1:1", false, new KeyedBridge()),
                activeClipCheckpoint, false)) {
            restored.currentRun = "run-cont";
            restored.currentClip = "clip-2";
            assertEquals(historicalEvidence, EvidenceRingBuffer.nodeCache().read(historicalKey, null, 1_200_000));
            sendRadarFrame(restored, 10, 1_400_000, box(0, 0, 200, 100), 15.0, 100);
            assertEquals(1_400_000L, expectedNextFrame.path("eventTimeUs").asLong());
            assertEquals("clip-2", expectedNextFrame.path("clipId").asText());
            assertEquals(expectedNextFrame, latestTracks(restored));
        }
        var restoredBridge = new KeyedBridge();
        restoredBridge.committedReceipts.add(continuityReceipt);
        try (var h = new Harness(new FastLaneFusionFunction(config, "http://127.0.0.1:1", false, restoredBridge),
                continuityCheckpoint, false)) {
            h.currentRun = "run-cont";
            startNextClip(h);
            h.submit(restoredBridge, continuityCommand);
            var receipts = h.receipts();
            assertEquals(1, receipts.size());
            assertEquals("run-cont", receipts.get(0).runId());
            assertEquals("cont-rev-1", receipts.get(0).revisionId());
            assertReceipt(receipts.get(0), "duplicate", "checkpoint_replay");
        }

        var checkpoint = new HashMap<String, List<?>>();
        try (var h = new Harness(new FastLaneFusionFunction(config, "http://127.0.0.1:1", false, new Bridge()), checkpoint, true)) {
            confirmRadarTrack(h);
            h.snapshot();
        }
        var fixture = relinkFixture(config);
        var replay = new Bridge();
        replay.committedReceipts.add(fixture.receipt());
        try (var h = new Harness(new FastLaneFusionFunction(config, "http://127.0.0.1:1", false, replay), checkpoint, false)) {
            h.submit(replay, fixture.command());
            assertTrue(h.receipts().isEmpty());
            sendFrame(h, 8, 1_000_000, box(0, 0, 200, 100));
            var receipts = h.receipts();
            assertEquals(1, receipts.size());
            assertReceipt(receipts.get(0), "duplicate", "checkpoint_replay");
            sendFrame(h, 10, 1_200_000, box(0, 0, 200, 100));
            assertEquals(fixture.originalCanonicalId(), latestTracks(h).path("tracks").get(0)
                    .path("track").path("canonicalTrackId").asText());
        }
    }

    @Test public void convergenceAndAlertUpdatesEmitV2FieldsWithNullUnknownRange() throws Exception {
        var bridge = new Bridge();
        try (var h = new Harness(new FastLaneFusionFunction(fixtureConfig(), "http://127.0.0.1:1", false, bridge))) {
            confirmRadarTrack(h);
            var track = latestTracks(h).path("tracks").get(0).path("track");
            String target = track.path("targetId").asText();
            String entity = track.path("canonicalEntityId").asText();
            assertFalse(target.isEmpty());
            assertFalse(entity.isEmpty());
            var fast = readRows(h, "fast").stream().filter(n -> entity.equals(n.path("canonicalEntityId").asText())
                    && n.path("alert").path("active").asBoolean()
                    && "close_range".equals(n.path("alert").path("reason").asText())).findFirst().orElseThrow();
            assertV2(fast, entity);
            var blind = new RevisionCommand(SCENARIO, RUN, target, 0, 800_000, RevisionCommand.BLIND_ZONE_ASSESS, null, CLIP,
                    "blind-v2-rev", null, null, null, null, "blind-v2-rev",
                    new RevisionCommand.RevisionScope("BLIND_ZONE_ASSESS", List.of(entity), List.of(), 800_000L, 1_600_000L),
                    null, null, .95, Map.of(), JSON.valueToTree(Map.of("startUs", 800_000L, "endUs", 1_600_000L,
                    "rangeLowM", 5.0, "rangeHighM", 20.0)), List.of(), "test", null);
            h.submit(bridge, blind);
            sendDualFrame(h, 8, 1_000_000, List.of(box(0, 0, 200, 100)), List.of());
            sendDualFrame(h, 10, 1_200_000, List.of(box(0, 0, 200, 100)), List.of());
            var updates = readRows(h, "updates");
            var convergence = updates.stream().filter(n -> "blind-v2-rev".equals(n.path("revisionReceipt").path("revisionId").asText())
                    && "applied".equals(n.path("revisionReceipt").path("status").asText())).findFirst().orElseThrow();
            assertV2(convergence, entity);
            var degraded = updates.stream().filter(n -> "DEGRADED".equals(n.path("alert").path("alertQuality").asText())
                    && target.equals(n.path("targetId").asText())
                    && n.path("eventTimeUs").asLong() >= 1_000_000L).findFirst().orElseThrow();
            assertV2(degraded, entity);
            assertTrue(degraded.path("alert").path("rangeM").isNull());
            assertTrue(degraded.path("track").path("rangeM").isNull());
        }
    }

    private static List<JsonNode> readRows(Harness h, String stream) throws Exception {
        var events = new ArrayList<JsonNode>();
        for (var row : h.rows) if (stream.equals(row.f0)) events.add(JSON.readTree(row.f1));
        return events;
    }

    private static void assertV2(JsonNode event, String entity) {
        assertEquals(2, event.path("schemaVersion").asInt());
        assertEquals(entity, event.path("canonicalEntityId").asText());
        assertTrue(event.path("entityVersion").asLong() > 0);
    }

    private static void startNextClip(Harness h) throws Exception {
        h.boundary("clip-1", 800_000, ClipBoundaryEvent.Phase.END);
        h.boundary("clip-2", 1_000_000, ClipBoundaryEvent.Phase.START);
        sendRadarFrame(h, 8, 1_200_000, box(0, 0, 200, 100), 15.0, 100);
    }

    private static void confirmRadarTrack(Harness h) throws Exception {
        for (long seq = 0; seq < 8; seq += 2) {
            sendRadarFrame(h, seq, (seq + 2) * 100_000, box(0, 0, 200, 100), 15.0, 100);
        }
    }

    private static JsonNode parseJson(String value) { try { return JSON.readTree(value); } catch (Exception e) { throw new AssertionError(e); } }

    private static RevisionCommand trustCommand(Harness h, String revision, JsonNode track) {
        String target = track.path("targetId").asText();
        assertFalse(target.isEmpty());
        return trustCommand(h.currentRun, h.currentClip, revision, revision, target,
                track.path("canonicalEntityId").asText(), 800_000, .95);
    }

    private static RevisionCommand trustCommand(String revision, String commandId, String target, String entity, long time, double trust) {
        return trustCommand(RUN, CLIP, revision, commandId, target, entity, time, trust);
    }

    private static RevisionCommand trustCommand(String run, String clip, String revision, String commandId,
                                                String target, String entity, long time, double trust) {
        return new RevisionCommand(SCENARIO, run, target, 0, time, RevisionCommand.SET_MODALITY_TRUST, null, clip,
                commandId, null, null, null, null, revision,
                new RevisionCommand.RevisionScope("SET_MODALITY_TRUST", List.of(entity), List.of(target), time, time + 800_000),
                null, null, .95, Map.of(), JSON.valueToTree(Map.of("fromUs", time, "untilUs", time + 800_000, "modality", "RADAR", "trustScore", trust)), List.of(), "test", null);
    }

    private static void sendDualFrame(Harness h, long seq, long time, List<DetectionBox> boxes, List<RadarPoint> points) throws Exception {
        sendFrameWithPoints(h, seq, time, boxes, points);
    }
    private static void sendRadarFrame(Harness h, long seq, long time, DetectionBox detection, double range, double u) throws Exception {
        sendFrameWithPoints(h, seq, time, List.of(detection), radarPoints(time, range, u));
    }

    private static List<RadarPoint> radarPoints(long time, double range, double u) {
        return List.of(new RadarPoint(time, range, 0, 0, 0, 0, 20, 0, 0, 0, u, 50, true),
                new RadarPoint(time, range + .1, 0, 0, 0, 0, 20, 0, 0, 0, u, 50, true),
                new RadarPoint(time, range - .1, 0, 0, 0, 0, 20, 0, 0, 0, u, 50, true));
    }
    private static void sendFrameWithPoints(Harness h, long seq, long time, List<DetectionBox> boxes, List<RadarPoint> points) throws Exception {
        var radar = new RadarSweepEvent(SCENARIO, h.currentRun, h.currentClip, time, time, points);
        h.send(FastLaneEnvelope.encode(JSON, new FastLaneEnvelope(seq, new NavInputEvent(null, radar, null, false), null)));
        var image = new ImageFrameEvent(SCENARIO, h.currentRun, h.currentClip, time, time, "test.jpg");
        var result = new DetectionResult(SCENARIO, h.currentRun, time, time, boxes, 0, "ok", "fixture");
        h.send(FastLaneEnvelope.encode(JSON, new FastLaneEnvelope(seq + 1, new NavInputEvent(image, null, null, false), result)));
    }

    private static RevisionCommand trustCmd(String id, long time, String entity, double trust) {
        return new RevisionCommand(SCENARIO, RUN, entity, 0, time, RevisionCommand.SET_MODALITY_TRUST, null, CLIP,
                id, null, null, null, null, id, new RevisionCommand.RevisionScope("SET_MODALITY_TRUST", List.of(entity), List.of(), time, time),
                null, null, trust, Map.of(), JSON.valueToTree(Map.of("trustScore", trust)), List.of(), "test", null);
    }

    private static RevisionCommand blindCmd(String id, String entity, long from, long until) {
        return new RevisionCommand(SCENARIO, RUN, entity, 0, from, RevisionCommand.BLIND_ZONE_ASSESS, null, CLIP,
                id, null, null, null, null, id, new RevisionCommand.RevisionScope("BLIND_ZONE_ASSESS", List.of(entity), List.of(), from, until),
                null, null, 0.95, Map.of(), JSON.valueToTree(Map.of("fromUs", from, "untilUs", until, "severity", "DEGRADED")), List.of(), "test", null);
    }
}
