package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.AlertState;
import cn.ship716.nav.contract.DetectionBox;
import cn.ship716.nav.contract.DetectionResult;
import cn.ship716.nav.contract.FusionConfig;
import cn.ship716.nav.contract.ImageFrameEvent;
import cn.ship716.nav.contract.RadarPoint;
import cn.ship716.nav.contract.RadarSweepEvent;
import cn.ship716.nav.contract.RevisionCommand;
import cn.ship716.nav.contract.RevisionReceipt;
import cn.ship716.nav.replay.ClipBoundaryEvent;
import cn.ship716.nav.replay.NavInputEvent;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.OperatorStateStore;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.TimerService;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.junit.Test;

import java.lang.reflect.Proxy;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.stream.Collectors;

import static cn.ship716.nav.contract.RevisionCommand.MERGE_ENTITY;
import static cn.ship716.nav.contract.RevisionCommand.SPLIT_ENTITY;
import static cn.ship716.nav.contract.RevisionReceipt.*;
import static org.junit.Assert.*;

public class RevisionConvergenceBlindTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String SCENARIO = "revision-blind", RUN = "replay", CLIP = "approach";
    private static final long FIRST_READY = 800_000, BOTH_READY = 1_600_000, WINDOW_END = 2_400_000;
    private static final Vessel PORT = new Vessel(100, 15.0);
    private static final Vessel STARBOARD = new Vessel(500, 16.0);
    private static final List<Vessel> BOTH = List.of(PORT, STARBOARD);

    @Test public void differentArrivalOrdersInEffectiveWindowConvergeToIdenticalEntityAndAlertState() throws Exception {
        var scene = new Scene();
        RevisionCommand merge;
        Map<Integer, String> expectedOwners;
        try (var ordered = new Harness(new HashMap<>())) {
            ordered.sendAll(scene.prefix);
            ordered.sendAll(scene.approach);
            var port = ordered.track(PORT);
            var starboard = ordered.track(STARBOARD);
            assertNotEquals(port.entity(), starboard.entity());
            assertEquals(2, ordered.activeAlerts().size());
            merge = merge("converge", "converge-order", port, starboard, FIRST_READY);
            assertCannotLink(ordered.submit(merge));
            ordered.sendAll(scene.probe);
            expectedOwners = ordered.owners();
            assertEquals(2, Set.copyOf(expectedOwners.values()).size());
        }

        var checkpoint = new HashMap<String, List<?>>();
        try (var early = new Harness(checkpoint)) {
            early.sendAll(scene.prefix);
            assertEquals(Set.of(PORT.x()), early.tracks().keySet());
            var waiting = early.submit(merge);
            assertEquals(WAITING, waiting.status());
            assertFalse(waiting.finalized());
            assertEquals(0, early.appliedCount(merge));
            assertEquals(1, early.activeAlerts().size());
            early.snapshot();
        }
        try (var restored = new Harness(checkpoint)) {
            restored.send(scene.approach.get(0));
            int beforeGap = restored.rows.size();
            restored.send(scene.approach.get(2));
            assertEquals("A sequence gap must hold the later image", beforeGap, restored.rows.size());
            restored.send(scene.approach.get(1));
            restored.sendAll(scene.approach.subList(3, scene.approach.size()));
            restored.sendAll(scene.probe);
            assertCannotLink(restored.receipts().stream().filter(r -> merge.revisionId().equals(r.revisionId())
                    && REJECTED.equals(r.status())).findFirst().orElseThrow());
            assertEquals(expectedOwners, restored.owners());
        }

        try (var interleaved = new Harness(new HashMap<>())) {
            interleaved.sendAll(scene.prefix);
            interleaved.sendAll(scene.approach.subList(0, 7));
            interleaved.send(scene.approach.get(8));
            interleaved.send(scene.approach.get(7));
            assertCannotLink(interleaved.submit(merge));
            interleaved.sendAll(scene.approach.subList(9, scene.approach.size()));
            interleaved.sendAll(scene.probe);
            assertEquals(expectedOwners, interleaved.owners());
        }
    }

    @Test public void cannotLinkRejectionAndConflictingPayloadSurviveCheckpointRestore() throws Exception {
        var scene = new Scene();
        var checkpoint = new HashMap<String, List<?>>();
        RevisionCommand merge, conflict;
        Map<Integer, String> independentOwners;
        try (var first = new Harness(checkpoint)) {
            scene.reachBoth(first);
            var port = first.track(PORT);
            var starboard = first.track(STARBOARD);
            merge = merge("explicit", "original", port, starboard, BOTH_READY);
            conflict = command("explicit", "conflict", MERGE_ENTITY, starboard.target(), BOTH_READY,
                    merge.scope().canonicalEntityIds(), WINDOW_END, null,
                    Map.of("survivorEntityId", starboard.entity(), "sourceEntityId", port.entity()));
            assertCannotLink(first.submit(merge));
            assertConflict(merge, first.submit(conflict));
            first.sendAll(scene.probe);
            independentOwners = first.owners();
            assertEquals(2, independentOwners.size());
            first.snapshot();
        }
        var next = scene.pair(2_000_000, BOTH);
        try (var restored = new Harness(checkpoint)) {
            restored.sendAll(next);
            assertEquals(independentOwners, restored.owners());
            assertEquals(2, Set.copyOf(restored.owners().values()).size());
        }
        try (var restored = new Harness(checkpoint)) {
            assertConflict(merge, restored.submit(conflict));
            restored.sendAll(next);
            assertEquals(independentOwners, restored.owners());
        }
    }

    @Test public void expiryAndRollbackAuditabilityWithLaterMutationGuardSurviveCheckpoints() throws Exception {
        var scene = new Scene();
        var checkpoint = new HashMap<String, List<?>>();
        RevisionCommand expiring, merge;
        RevisionReceipt expired, rejectedMerge;
        Map<Integer, String> originalOwners;
        try (var first = new Harness(checkpoint)) {
            first.sendAll(scene.prefix);
            var port = first.track(PORT);
            expiring = command("expiring", "expiring-command", MERGE_ENTITY, port.target(), FIRST_READY,
                    List.of(port.entity(), "absent-entity"), 850_000L, null,
                    Map.of("survivorEntityId", port.entity(), "sourceEntityId", "absent-entity"));
            var waiting = first.submit(expiring);
            assertEquals(WAITING, waiting.status());
            assertFalse(waiting.finalized());
            first.sendAll(scene.approach);
            var outcomes = first.receipts().stream().filter(r -> expiring.revisionId().equals(r.revisionId())).toList();
            assertEquals(List.of(WAITING, EXPIRED), outcomes.stream().map(RevisionReceipt::status).toList());
            expired = outcomes.get(1);
            assertEquals("revision_expired", expired.reason());
            assertTrue(expired.finalized());
            assertTrue(expired.emittedAtUs() > expiring.expiresAtUs());
            originalOwners = first.owners();
            assertEquals(2, Set.copyOf(originalOwners.values()).size());
            merge = merge("compensate", "first-merge", first.track(PORT), first.track(STARBOARD), BOTH_READY);
            rejectedMerge = first.submit(merge);
            assertCannotLink(rejectedMerge);
            first.snapshot();
        }
        try (var restored = new Harness(checkpoint)) {
            assertDuplicate(expired, restored.submit(expiring), "revision_expired");
            restored.sendAll(scene.probe);
            assertEquals(originalOwners, restored.owners());
            assertCannotLink(rejectedMerge);
            assertEquals(REJECTED, restored.submit(merge).status());
        }
    }

    private static void assertCannotLink(RevisionReceipt receipt) {
        assertEquals(REJECTED, receipt.status());
        assertEquals("cannot_link", receipt.reason());
        assertTrue(receipt.finalized());
        assertTrue(receipt.afterVersions().isEmpty());
    }

    private static Projection assertConverged(Harness h, RevisionCommand command, RevisionReceipt baseline,
                                               String survivor) throws Exception {
        var applied = h.receipts().stream().filter(r -> command.revisionId().equals(r.revisionId())
                && APPLIED.equals(r.status())).toList();
        assertEquals(1, applied.size());
        var actual = applied.get(0);
        assertTrue(actual.finalized());
        assertTrue(actual.emittedAtUs() <= command.expiresAtUs());
        assertTrue(actual.canonicalEntityIds().contains(survivor));
        assertEquals(baseline.canonicalEntityIds(), actual.canonicalEntityIds());
        assertEquals(baseline.beforeVersions(), actual.beforeVersions());
        assertEquals(baseline.afterVersions(), actual.afterVersions());
        assertEquals(Set.copyOf(command.scope().canonicalEntityIds()), actual.beforeVersions().keySet());
        assertAdvancedVersions(actual);
        var tracks = h.tracks();
        assertMergedTracks(survivor, actual, tracks);
        var alerts = h.activeAlerts();
        assertEquals(2, alerts.size());
        assertEquals(Set.of(survivor), alerts.stream().map(AlertState::canonicalEntityId).collect(java.util.stream.Collectors.toSet()));
        assertEquals(2, alerts.stream().map(AlertState::riskEpisodeId).distinct().count());
        for (var alert : alerts) {
            assertNotNull(alert.rangeM());
            assertTrue(alert.rangeM() <= fixtureConfig().redAlertRangeM);
        }
        return new Projection(Set.copyOf(h.owners().values()), actual.afterVersions(), alerts.stream()
                .map(AlertState::riskEpisodeId).collect(java.util.stream.Collectors.toSet()));
    }

    private static void assertAdvancedVersions(RevisionReceipt receipt) {
        assertFalse(receipt.beforeVersions().isEmpty());
        receipt.beforeVersions().forEach((entity, version) ->
                assertEquals(Long.valueOf(version + 1), receipt.afterVersions().get(entity)));
    }

    private static void assertMergedTracks(String survivor, RevisionReceipt receipt, Map<Integer, TrackIdentity> tracks) {
        assertEquals(Set.of(PORT.x(), STARBOARD.x()), tracks.keySet());
        for (var track : tracks.values()) {
            assertEquals(survivor, track.entity());
            assertEquals(Long.valueOf(track.entityVersion()), receipt.afterVersions().get(survivor));
        }
    }

    private static void assertDuplicate(RevisionReceipt original, RevisionReceipt replay, String reason) {
        assertEquals("duplicate", replay.status());
        assertEquals(reason, replay.reason());
        assertEquals(original.revisionId(), replay.revisionId());
        assertEquals(original.version(), replay.version());
        assertEquals(original.canonicalEntityIds(), replay.canonicalEntityIds());
        assertEquals(original.beforeVersions(), replay.beforeVersions());
        assertEquals(original.afterVersions(), replay.afterVersions());
        assertTrue(replay.finalized());
    }

    private static void assertConflict(RevisionCommand original, RevisionReceipt conflict) {
        assertEquals(REJECTED, conflict.status());
        assertEquals("revision_id_conflict", conflict.reason());
        assertEquals(original.revisionId(), conflict.revisionId());
        assertTrue(conflict.finalized());
        assertTrue(conflict.afterVersions().isEmpty());
    }

    private static RevisionCommand merge(String revision, String commandId, TrackIdentity port, TrackIdentity starboard,
                                         long time) {
        return command(revision, commandId, MERGE_ENTITY, starboard.target(), time,
                List.of(port.entity(), starboard.entity()), WINDOW_END, null,
                Map.of("survivorEntityId", port.entity(), "sourceEntityId", starboard.entity()));
    }

    private static RevisionCommand rollback(String id, TrackIdentity track, long time, RevisionCommand original) {
        return command(id, id, original.operation(), track.target(), time, List.of(), null, original.revisionId(), Map.of());
    }

    private static RevisionCommand command(String revision, String commandId, String op, String target, long time,
                                           List<String> entities, Long expiry, String rollbackOf, Map<String, ?> payload) {
        var scope = entities.isEmpty() ? null : new RevisionCommand.RevisionScope(op, entities, List.of(), null, null);
        return new RevisionCommand(SCENARIO, RUN, target, -1, time, op, null, CLIP, commandId, null, null, null, null,
                revision, scope, null, expiry, .95, Map.of(), JSON.valueToTree(payload), List.of(), "blind-test", rollbackOf);
    }

    private static FusionConfig fixtureConfig() {
        var config = new FusionConfig();
        config.outOfOrderUs = config.pairingWindowUs = 0;
        config.maxCoastFrames = 2;
        return config;
    }

    private record TrackIdentity(String target, String entity, long entityVersion) {}
    private record Projection(Set<String> entities, Map<String, Long> versions, Set<String> activeRiskEpisodes) {}

    private record Vessel(int x, double range) {
        DetectionBox box() {
            return new DetectionBox(x - 100, 0, x + 100, 100, .99, 0, "ship");
        }

        List<RadarPoint> points(long time) {
            return List.of(point(time, range - .1), point(time, range), point(time, range + .1));
        }

        private RadarPoint point(long time, double distance) {
            return new RadarPoint(time, distance, 0, 0, 0, 0, 20, 0, 0, 0, x, 50, true);
        }
    }

    private static final class Scene {
        final List<FastLaneEnvelope> prefix = new ArrayList<>();
        final List<FastLaneEnvelope> approach = new ArrayList<>();
        final List<FastLaneEnvelope> probe;
        private long seq;

        Scene() {
            var start = new ClipBoundaryEvent(SCENARIO, RUN, CLIP, 0, 0, ClipBoundaryEvent.Phase.START);
            prefix.add(new FastLaneEnvelope(seq++, new NavInputEvent(null, null, start, false), null));
            for (long time = 200_000; time <= FIRST_READY; time += 200_000) {
                prefix.addAll(pair(time, List.of(PORT)));
            }
            for (long time = 1_000_000; time <= BOTH_READY; time += 200_000) {
                approach.add(radar(time - 60_000, BOTH));
                approach.addAll(pair(time, BOTH));
            }
            probe = pair(1_800_000, BOTH);
        }

        void reachBoth(Harness h) throws Exception {
            h.sendAll(prefix);
            h.sendAll(approach);
        }

        List<FastLaneEnvelope> pair(long time, List<Vessel> vessels) {
            var radar = radar(time, vessels);
            var image = new ImageFrameEvent(SCENARIO, RUN, CLIP, time, time, "fixture.jpg");
            var boxes = vessels.stream().map(Vessel::box).toList();
            var result = new DetectionResult(SCENARIO, RUN, time, time, boxes, 0, "ok", "fixture");
            return List.of(radar, new FastLaneEnvelope(seq++, new NavInputEvent(image, null, null, false), result));
        }

        private FastLaneEnvelope radar(long time, List<Vessel> vessels) {
            var points = vessels.stream().flatMap(vessel -> vessel.points(time).stream()).toList();
            var sweep = new RadarSweepEvent(SCENARIO, RUN, CLIP, time, time, points);
            return new FastLaneEnvelope(seq++, new NavInputEvent(null, sweep, null, false), null);
        }
    }

    private static final class Harness implements AutoCloseable {
        final List<Tuple2<String, String>> rows = new ArrayList<>();
        final FastLaneFusionFunction function;
        final FastLaneFusionFunction.Context context;
        final Bridge bridge;
        final Collector<Tuple2<String, String>> collector = new Collector<>() {
            @Override public void collect(Tuple2<String, String> row) { rows.add(row); }
            @Override public void close() {}
        };

        Harness(Map<String, List<?>> checkpoint) throws Exception {
            this(checkpoint, List.of());
        }

        Harness(Map<String, List<?>> checkpoint, List<RevisionReceipt> committed) throws Exception {
            bridge = new Bridge(committed);
            function = new FastLaneFusionFunction(fixtureConfig(), "http://127.0.0.1:1", false, bridge);
            var store = (OperatorStateStore) Proxy.newProxyInstance(OperatorStateStore.class.getClassLoader(),
                    new Class<?>[]{OperatorStateStore.class}, (proxy, method, args) -> {
                        var name = ((ListStateDescriptor<?>) args[0]).getName();
                        return Proxy.newProxyInstance(ListState.class.getClassLoader(), new Class<?>[]{ListState.class},
                                (state, operation, values) -> switch (operation.getName()) {
                                    case "get" -> checkpoint.getOrDefault(name, List.of());
                                    case "update" -> {
                                        checkpoint.put(name, List.copyOf((List<?>) values[0]));
                                        yield null;
                                    }
                                    default -> throw new UnsupportedOperationException(operation.getName());
                                });
                    });
            function.initializeState(proxy(FunctionInitializationContext.class,
                    Map.of("getOperatorStateStore", store, "isRestored", !checkpoint.isEmpty())));
            function.open(null);
            context = function.new Context() {
                @Override public Long timestamp() { return null; }
                @Override public TimerService timerService() { throw new UnsupportedOperationException(); }
                @Override public Tuple2<String, String> getCurrentKey() { return Tuple2.of(SCENARIO, RUN); }
                @Override public <X> void output(OutputTag<X> tag, X value) {
                    assertSame(FastLaneFusionFunction.REVIEWS, tag);
                }
            };
        }

        void sendAll(List<FastLaneEnvelope> envelopes) throws Exception {
            for (var envelope : envelopes) send(envelope);
        }

        void send(FastLaneEnvelope envelope) throws Exception {
            process(FastLaneEnvelope.encode(JSON, envelope));
        }

        private void process(String payload) throws Exception {
            function.processElement(Tuple3.of(SCENARIO, RUN, payload), context, collector);
        }

        void snapshot() throws Exception {
            function.snapshotState(proxy(FunctionSnapshotContext.class, Map.of()));
        }

        RevisionReceipt submit(RevisionCommand command) throws Exception {
            int start = rows.size();
            assertTrue(bridge.offerRevision(new RevisionTransport.Submission(command.commandId(), command, "{}")));
            process(ReviewBridge.TICK);
            var found = receipts(rows.subList(start, rows.size())).stream()
                    .filter(r -> command.commandId().equals(r.commandId())).toList();
            assertEquals("One response per submission", 1, found.size());
            return found.get(0);
        }

        List<RevisionReceipt> receipts() throws Exception { return receipts(rows); }

        private List<RevisionReceipt> receipts(List<Tuple2<String, String>> selected) throws Exception {
            var result = new ArrayList<RevisionReceipt>();
            for (var row : selected) {
                if ("receipts".equals(row.f0)) result.add(JSON.readValue(row.f1, RevisionReceipt.class));
            }
            return result;
        }

        long appliedCount(RevisionCommand command) throws Exception {
            return receipts().stream().filter(r -> command.revisionId().equals(r.revisionId())
                    && APPLIED.equals(r.status())).count();
        }

        Map<Integer, TrackIdentity> tracks() throws Exception {
            for (int i = rows.size() - 1; i >= 0; i--) {
                if (!"tracks".equals(rows.get(i).f0)) continue;
                var tracks = new HashMap<Integer, TrackIdentity>();
                for (JsonNode observation : JSON.readTree(rows.get(i).f1).required("tracks")) {
                    var track = observation.required("track");
                    if (!"CONFIRMED".equals(track.required("trackPhase").asText())) continue;
                    String entity = track.required("canonicalEntityId").asText();
                    assertFalse(entity.isBlank());
                    var identity = new TrackIdentity(track.required("targetId").asText(), entity,
                            track.required("entityVersion").longValue());
                    assertNull(tracks.put(track.required("centerX").asInt(), identity));
                }
                return tracks;
            }
            throw new AssertionError("No frame projection emitted");
        }

        TrackIdentity track(Vessel vessel) throws Exception {
            var track = tracks().get(vessel.x());
            assertNotNull("No confirmed track at x=" + vessel.x(), track);
            return track;
        }

        Map<Integer, String> owners() throws Exception {
            return tracks().entrySet().stream().collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue().entity()));
        }

        List<AlertState> activeAlerts() throws Exception {
            var latest = new HashMap<String, AlertState>();
            for (var row : rows) {
                if (!"fast".equals(row.f0) && !"updates".equals(row.f0)) continue;
                var node = JSON.readTree(row.f1).path("alert");
                if (!node.isObject()) continue;
                var alert = JSON.treeToValue(node, AlertState.class);
                assertNotNull(alert.alertId());
                latest.put(alert.alertId(), alert);
            }
            return latest.values().stream().filter(AlertState::active).toList();
        }

        @Override public void close() throws Exception { function.close(); }
    }

    private static <T> T proxy(Class<T> type, Map<String, ?> methods) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, (proxy, method, args) -> {
            if (methods.containsKey(method.getName())) return methods.get(method.getName());
            throw new UnsupportedOperationException(method.getName());
        }));
    }

    private static final class Bridge implements ReviewBridge {
        private final Queue<Submission> submissions = new ArrayDeque<>();
        private final List<RevisionReceipt> committed;

        Bridge(List<RevisionReceipt> committed) { this.committed = committed; }
        @Override public boolean reviewsEnabled() { return false; }
        @Override public boolean admit(String scenario, String run, String attempt) { return false; }
        @Override public void complete(String scenario, String run, String attempt) {}
        @Override public boolean hasOutstanding(String scenario, String run) { return false; }
        @Override public String pollReviewResult(String scenario, String run) { return null; }
        @Override public boolean offerRevision(Submission submission) { return submissions.offer(submission); }
        @Override public Submission pollRevision(String scenario, String run) { return submissions.poll(); }
        @Override public List<RevisionReceipt> loadCommittedReceipts() { return committed; }
        @Override public void clipFinished(String scenario, String run, String clip) {}
    }
}
