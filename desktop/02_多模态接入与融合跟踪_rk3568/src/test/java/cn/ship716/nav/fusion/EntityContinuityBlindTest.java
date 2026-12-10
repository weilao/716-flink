package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.AlertState;
import cn.ship716.nav.contract.AnomalyEvent;
import cn.ship716.nav.contract.DetectionBox;
import cn.ship716.nav.contract.DetectionResult;
import cn.ship716.nav.contract.FastSinkEvent;
import cn.ship716.nav.contract.FusionConfig;
import cn.ship716.nav.contract.ImageFrameEvent;
import cn.ship716.nav.contract.RadarPoint;
import cn.ship716.nav.contract.RadarSweepEvent;
import cn.ship716.nav.contract.RevisionCommand;
import cn.ship716.nav.contract.RevisionReceipt;
import cn.ship716.nav.contract.SlowSinkEvent;
import cn.ship716.nav.contract.TrackState;
import cn.ship716.nav.contract.TargetInvariant;
import cn.ship716.nav.replay.NavInputEvent;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import static cn.ship716.nav.contract.EntityIdentity.TrackPhase.CONFIRMED;
import static cn.ship716.nav.contract.EntityIdentity.TrackPhase.RETIRED;
import static cn.ship716.nav.contract.ModalityState.BIMODAL_CONFIRMED;
import static org.junit.Assert.*;

public class EntityContinuityBlindTest {
    @Test
    public void intermittentReappearanceAcrossFrameRatesPreservesEntityViaMerge() throws Exception {
        for (long stepUs : new long[]{150_000, 400_000}) {
            Scene scene = new Scene("intermittent-" + stepUs, config -> {
                config.maxCoastFrames = 1;
                config.alertRaiseConsecutiveSweeps = 3;
                config.dualCoastMaxUs = 4_000_000;
            });
            for (int i = 0; i < 6; i++) scene.push(stepUs, ship(120, 15));
            TrackState original = scene.at(120);
            assertEquals(CONFIRMED, original.trackPhase());
            assertEquals(BIMODAL_CONFIRMED, original.modalityState());
            assertEquals(1, scene.urgent.size());
            AlertState red = scene.urgent.get(0).alert();
            assertTrue(red.active());
            assertTrue(red.rangeM() < scene.config.redAlertRangeM);
            assertEquals(original.canonicalEntityId(), red.canonicalEntityId());

            scene.push(stepUs);
            assertEquals(original.targetId(), scene.tracks().get(0).targetId());
            scene.push(stepUs);
            assertTrue(scene.tracks().isEmpty());
            assertEquals(RETIRED, scene.registry().tracklet(original.targetId()).phase());

            // The 70 px displacement between 100 px boxes leaves an IoU of 30/170.
            scene.push(stepUs, ship(190, 15));
            String newTarget = scene.at(190).targetId();
            assertNotEquals(original.targetId(), newTarget);
            assertEquals(Set.of(original.targetId()), scene.engine.candidatesFor(newTarget).keySet());
            int confirmationObservations = Math.max(scene.config.admissionMinObservations,
                    (int) Math.ceil(scene.config.admissionMinDurationUs / (double) stepUs) + 1);
            for (int i = 1; i < confirmationObservations; i++) scene.push(stepUs, ship(190, 15));
            AnomalyEvent candidate = scene.anomalies.stream()
                    .filter(event -> event.type() == AnomalyEvent.Type.OCCLUSION_RELINK)
                    .filter(event -> newTarget.equals(event.targetId())).findFirst().orElseThrow();
            assertEquals(original.targetId(), candidate.candidateTrackId());
            scene.push(stepUs, ship(190, 15));
            TrackState replacement = scene.at(190);
            assertEquals(newTarget, replacement.targetId());
            assertEquals(CONFIRMED, replacement.trackPhase());
            assertNotEquals(original.canonicalEntityId(), replacement.canonicalEntityId());
            assertEquals(scene.urgent.toString(), 1, scene.urgent.size());

            RevisionReceipt receipt = scene.merge(original, replacement, 0.96);
            assertEquals(receipt.reason(), RevisionReceipt.APPLIED, receipt.status());
            scene.push(stepUs, ship(190, 15));
            TrackState continued = scene.at(190);
            assertEquals(newTarget, continued.targetId());
            assertEquals(original.canonicalEntityId(), continued.canonicalEntityId());
            assertTrue(continued.entityVersion() > original.entityVersion());
            assertEquals(Long.valueOf(continued.entityVersion()), receipt.afterVersions().get(red.canonicalEntityId()));
            for (int i = 0; i < 3; i++) scene.push(stepUs, ship(190, 15));
            assertEquals(BIMODAL_CONFIRMED, scene.at(190).modalityState());
            assertEquals(scene.urgent.toString(), 1, scene.urgent.size());
            List<AlertState> lifecycle = scene.alertUpdates().stream()
                    .filter(alert -> red.alertId().equals(alert.alertId())).toList();
            assertTrue(lifecycle.toString(), lifecycle.stream().anyMatch(alert -> "evidence_held".equals(alert.reason())));
            assertTrue(lifecycle.stream().allMatch(alert -> red.alertId().equals(alert.alertId())));
        }
    }

    @Test
    public void missingEvidenceOrExcessiveGapNeverForceMergesSeparateTracks() throws Exception {
        Scene scene = new Scene("missing-then-expired", config -> {
            config.maxCoastFrames = 0;
            config.maxOcclusionGapUs = 900_000;
        });
        for (int i = 0; i < 4; i++) scene.push(200_000, ship(120, 34));
        TrackState original = scene.at(120);
        assertEquals(CONFIRMED, original.trackPhase());
        scene.push(200_000);
        scene.push(1_000_000);
        assertTrue(scene.tracks().isEmpty());
        assertEquals(RETIRED, scene.registry().tracklet(original.targetId()).phase());
        assertTrue(scene.time - original.eventTimeUs() > scene.config.maxOcclusionGapUs);
        assertTrue(scene.anomalies.stream().anyMatch(event -> event.type() == AnomalyEvent.Type.MISSING_EVIDENCE));

        for (int i = 0; i < 4; i++) scene.push(200_000, ship(125, 34));
        TrackState later = scene.at(125);
        assertEquals(CONFIRMED, later.trackPhase());
        assertNotEquals(original.targetId(), later.targetId());
        assertNotEquals(original.canonicalEntityId(), later.canonicalEntityId());
        assertTrue(scene.engine.candidatesFor(later.targetId()).isEmpty());
        assertFalse(scene.anomalies.stream().anyMatch(event -> event.type() == AnomalyEvent.Type.OCCLUSION_RELINK
                && later.targetId().equals(event.targetId())));

        RevisionReceipt rejected = scene.merge(original, later, 0.25);
        assertEquals(RevisionReceipt.REJECTED, rejected.status());
        assertEquals("insufficient_confidence", rejected.reason());
        for (int i = 0; i < 3; i++) {
            scene.push(200_000, ship(125, 34));
            assertEquals(Set.of(later.canonicalEntityId()), scene.activeEntities());
            assertEquals(later.targetId(), scene.at(125).targetId());
            assertEquals(later.entityVersion(), scene.at(125).entityVersion());
        }
        assertEquals(original.canonicalEntityId(), scene.registry().resolve(original.targetId()));
        assertEquals(Long.valueOf(original.entityVersion()), scene.registry().version(original.canonicalEntityId()));
        assertTrue(scene.registry().history().isEmpty());
    }

    @Test
    public void trackletRotationUpdatesMembershipAndVersionMonotonicallyWithoutDuplicateEntities() throws Exception {
        Scene scene = new Scene("membership-rotation", config -> config.maxCoastFrames = 0);
        for (int i = 0; i < 4; i++) scene.push(200_000, ship(160, 36));
        TrackState first = scene.at(160);
        assertEquals(scene.clip + "/track/1", first.targetId());
        String root = first.canonicalEntityId();
        assertEquals(Set.of(first.targetId()), scene.registry().entity(root).members().keySet());
        scene.push(200_000);
        assertTrue(scene.activeEntities().isEmpty());
        assertEquals(RETIRED, scene.registry().tracklet(first.targetId()).phase());

        scene.push(200_000, ship(210, 36));
        scene.push(200_000, ship(210, 36));
        TrackState second = scene.at(210);
        assertEquals(scene.clip + "/track/2", second.targetId());
        assertNotEquals(root, second.canonicalEntityId());
        assertEquals(Set.of(second.canonicalEntityId()), scene.activeEntities());
        assertEquals(Set.of(first.targetId()), scene.engine.candidatesFor(second.targetId()).keySet());

        RevisionReceipt receipt = scene.merge(first, second, 0.94);
        assertEquals(receipt.reason(), RevisionReceipt.APPLIED, receipt.status());
        assertEquals(Long.valueOf(first.entityVersion()), receipt.beforeVersions().get(root));
        long version = receipt.afterVersions().get(root);
        assertTrue(version > first.entityVersion());
        var members = scene.registry().entity(root).members();
        assertEquals(Set.of(first.targetId(), second.targetId()), members.keySet());
        assertEquals(RETIRED, members.get(first.targetId()).phase());
        assertEquals(CONFIRMED, members.get(second.targetId()).phase());
        for (int offset : new int[]{0, 5, 10, 15}) {
            scene.push(200_000, ship(210 + offset, 36));
            assertEquals(Set.of(root), scene.activeEntities());
            assertEquals(1, scene.tracks().size());
            TrackState active = scene.tracks().get(0);
            assertEquals(second.targetId(), active.targetId());
            assertEquals(CONFIRMED, active.trackPhase());
            assertEquals(version, active.entityVersion());
        }
    }

    record Ship(int x, double range, double radialSpeed) {
        DetectionBox box() { return new DetectionBox(x - 50, 0, x + 50, 100, 0.99, 0, "ship"); }
    }

    static Ship ship(int x, double range) { return new Ship(x, range, 0); }

    static final class Scene implements FusionEngine.Outputs {
        private static final String SCENARIO = "entity-blind-test";
        private static final String RUN = "test";
        private static final ObjectMapper JSON = new ObjectMapper();

        final FusionConfig config = new FusionConfig();
        final String clip;
        final FusionEngine engine;
        final List<FastSinkEvent> urgent = new ArrayList<>();
        final List<SlowSinkEvent> updates = new ArrayList<>();
        final List<AnomalyEvent> anomalies = new ArrayList<>();
        long time;
        private FrameTracks frame;
        private int revisionSequence;

        Scene(String clip, Consumer<FusionConfig> configure) {
            this.clip = clip;
            config.outOfOrderUs = config.pairingWindowUs = 0;
            configure.accept(config);
            engine = new FusionEngine(config, SCENARIO, RUN, clip, 0);
            EvidenceRingBuffer.nodeCache().clear(engine.evidenceKey());
        }

        void push(long stepUs, Ship... ships) throws Exception {
            time += stepUs;
            var points = new ArrayList<RadarPoint>();
            for (Ship ship : ships) {
                if (!Double.isFinite(ship.range())) continue;
                for (double offset : new double[]{-0.1, 0, 0.1}) {
                    points.add(new RadarPoint(time, ship.range() + offset, ship.radialSpeed(), ship.radialSpeed(),
                            0, 0, 20, 0, 0, 0, ship.x(), 50, true));
                }
            }
            if (!points.isEmpty()) {
                var radar = new RadarSweepEvent(SCENARIO, RUN, clip, time, time, points);
                engine.accept(new NavInputEvent(null, radar, null, false), null, this);
            }
            var image = new ImageFrameEvent(SCENARIO, RUN, clip, time, time, "frame-" + time + ".jpg");
            var boxes = Arrays.stream(ships).map(Ship::box).toList();
            var detection = new DetectionResult(SCENARIO, RUN, time, time, boxes, 0, "ok", "fixture");
            engine.accept(new NavInputEvent(image, null, null, false), detection, this);
            if (points.isEmpty()) engine.onIdle(this);
            assertEquals(time, frame.eventTimeUs());
        }

        EntityRegistry registry() { return engine.entityRegistry(); }

        List<TrackState> tracks() { return frame.tracks().stream().map(FrameTracks.Observation::track).toList(); }

        TrackState at(int x) {
            return frame.tracks().stream().filter(row -> row.bbox() != null && row.bbox().x1() == x - 50)
                    .map(FrameTracks.Observation::track).findFirst()
                    .orElseThrow(() -> new AssertionError("No observation at x=" + x + ": " + frame.tracks()));
        }

        Set<String> activeEntities() {
            return tracks().stream().filter(track -> track.trackPhase() == CONFIRMED)
                    .map(TrackState::canonicalEntityId).collect(Collectors.toSet());
        }

        List<AlertState> alertUpdates() {
            return updates.stream().map(SlowSinkEvent::alert).filter(alert -> alert != null).toList();
        }

        RevisionReceipt merge(TrackState survivor, TrackState source, double confidence) throws Exception {
            if (engine.reviewCandidatesFor(source.targetId()).isEmpty()) {
                String root = survivor.canonicalEntityId();
                String other = source.canonicalEntityId();
                return revise(RevisionCommand.MERGE_ENTITY, source, List.of(root, other), List.of(), confidence,
                        Map.of(root, survivor.entityVersion(), other, source.entityVersion()),
                        JSON.valueToTree(Map.of("survivorEntityId", root, "sourceEntityId", other)));
            }
            var anomaly = anomalies.stream().filter(event -> event.type() == AnomalyEvent.Type.OCCLUSION_RELINK
                            && source.targetId().equals(event.targetId())
                            && survivor.targetId().equals(event.candidateTrackId()))
                    .findFirst().orElseThrow();
            long asOf = engine.latestFrameTimeUs();
            var history = new ArrayList<EvidenceRingBuffer.Evidence>();
            history.addAll(EvidenceRingBuffer.nodeCache().read(engine.evidenceKey(), source.targetId(), asOf));
            history.addAll(EvidenceRingBuffer.nodeCache().read(engine.evidenceKey(), survivor.targetId(), asOf));
            var candidateVersions = engine.reviewCandidatesFor(source.targetId());
            var expectedEntities = new TreeMap<String, Long>();
            for (var item : history) if (item.track().canonicalEntityId() != null)
                expectedEntities.merge(item.track().canonicalEntityId(), item.track().entityVersion(), Math::max);
            var input = new ReviewInput("relink-review", "relink-attempt", anomaly,
                    anomaly.eventTimeUs() + config.reviewWaitUs, candidateVersions, history,
                    List.of(), expectedEntities, source);
            var hypothesis = engine.reviewEvidence(input, asOf).hypothesis();
            String survivorRoot = survivor.canonicalEntityId();
            String sourceRoot = source.canonicalEntityId();
            var versions = Map.of(survivorRoot, expectedEntities.get(survivorRoot),
                    sourceRoot, expectedEntities.get(sourceRoot));
            var prior = history.stream().map(EvidenceRingBuffer.Evidence::track)
                    .filter(track -> survivor.targetId().equals(track.targetId()))
                    .max(Comparator.comparingLong(TrackState::eventTimeUs)).orElseThrow();
            var bindings = List.of(
                    new TargetInvariant.Binding(source.targetId(), source.trackletIdentity().trackletId(),
                            source.trackletIdentity().trackletVersion(), sourceRoot, source.trackPhase()),
                    new TargetInvariant.Binding(prior.targetId(), prior.trackletIdentity().trackletId(),
                            prior.trackletIdentity().trackletVersion(), survivorRoot, prior.trackPhase()));
            var refs = List.of("review:" + anomaly.eventTimeUs(),
                    "track:" + survivor.targetId() + "@" + prior.eventTimeUs());
            var reads = new TreeMap<String, Long>();
            versions.forEach((entity, version) -> reads.put("entity:" + entity, version));
            reads.put("tracklet:" + source.trackletIdentity().trackletId(), source.trackletIdentity().trackletVersion());
            reads.put("tracklet:" + prior.trackletIdentity().trackletId(), prior.trackletIdentity().trackletVersion());
            var writes = new TreeMap<String, Long>();
            versions.forEach((entity, version) -> writes.put("entity:" + entity, version));
            var invariant = new TargetInvariant(bindings, anomaly.windowStartUs(), anomaly.eventTimeUs(),
                    TargetInvariant.digest(refs), reads, writes);
            var payload = JSON.createObjectNode().put("survivorEntityId", survivorRoot)
                    .put("sourceEntityId", sourceRoot).put("hypothesisId", hypothesis.id())
                    .put("generation", hypothesis.generation()).put("candidateGraphEpoch", hypothesis.candidateGraphEpoch())
                    .put("validUntil", hypothesis.validUntilUs()).put("relinkPhysicsFeasible", true)
                    .put("relinkPhysicsScore", .9).put("relinkPhysicsGapUs", anomaly.eventTimeUs() - prior.eventTimeUs())
                    .put("relinkVisualScore", .95).put("relinkVisualMargin", .2);
            var scope = new RevisionCommand.RevisionScope(RevisionCommand.MERGE_ENTITY,
                    List.of(survivorRoot, sourceRoot), List.of(), anomaly.windowStartUs(), anomaly.eventTimeUs());
            var command = new RevisionCommand(SCENARIO, RUN, source.targetId(), source.revision(),
                    anomaly.eventTimeUs(), RevisionCommand.MERGE_ENTITY, refs.get(0), clip,
                    clip + "/agent-merge/" + (++revisionSequence), survivorRoot, null, survivor.targetId(),
                    anomaly, clip + "/agent-revision/" + revisionSequence, scope, anomaly.eventTimeUs(),
                    hypothesis.validUntilUs(), confidence, versions, payload, refs, config.policyVersion, null, invariant);
            return engine.submit(command, this);
        }

        RevisionReceipt split(TrackState branch) throws Exception {
            String root = branch.canonicalEntityId();
            List<String> members = List.of(branch.targetId());
            return revise(RevisionCommand.SPLIT_ENTITY, branch, List.of(root), members, 0.97,
                    Map.of(root, branch.entityVersion()),
                    JSON.valueToTree(Map.of("originalEntityId", root, "members", members)));
        }

        private RevisionReceipt revise(String operation, TrackState target, List<String> roots, List<String> members,
                                       double confidence, Map<String, Long> versions, JsonNode payload) throws Exception {
            String revisionId = clip + "/revision/" + ++revisionSequence;
            var scope = new RevisionCommand.RevisionScope(operation, roots, members, null, null);
            var command = new RevisionCommand(SCENARIO, RUN, target.targetId(), target.revision(), time, operation,
                    null, clip, revisionId, null, null, null, null, revisionId, scope, null, null,
                    confidence, versions, payload, List.of(), config.policyVersion, null);
            return engine.submit(command, this);
        }

        @Override public void tracks(FrameTracks value) { frame = value; }
        @Override public void urgent(FastSinkEvent event) { urgent.add(event); }
        @Override public void update(SlowSinkEvent event) { updates.add(event); }
        @Override public void anomaly(AnomalyEvent event) { anomalies.add(event); }
        @Override public void relinkReview(AnomalyEvent event) { anomalies.add(event); }
    }
}
