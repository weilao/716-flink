package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.AnomalyEvent;
import cn.ship716.nav.contract.TrackState;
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
import cn.ship716.nav.replay.NavInputEvent;
import java.util.ArrayList;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.List;
import java.util.Map;
import org.junit.Test;
import static org.junit.Assert.*;

public class Phase1FaultReplayTest {
    @Test public void crossingRequiresAnIdentifiableOneToOneAssignment() {
        var mixed = CompetitionAssignment.resolve(new double[][] {{.2, .23}, {.23, .2}}, 2, 1.2, .08);
        assertArrayEquals(new int[] {-1, -1}, mixed.matches());
        assertArrayEquals(new boolean[] {true, true}, mixed.ambiguousDetections());
        var separated = CompetitionAssignment.resolve(new double[][] {{.2, .6}, {.6, .2}}, 2, 1.2, .08);
        assertArrayEquals(new int[] {0, 1}, separated.matches());
        var birth = CompetitionAssignment.resolve(new double[][] {{1.17}}, 1, 1.2, .08);
        assertArrayEquals(new int[] {-1}, birth.matches());
    }

    @Test public void graphGenerationAndHardDeadlineSurviveTwoGapsAndCheckpoint() throws Exception {
        var hypothesis = new RelinkHypothesis("run/track/hypothesis", 1_000_000);
        hypothesis.updateGraph(List.of("A"), false);
        fill(hypothesis, 0);
        assertTrue(hypothesis.ready(400_000));
        hypothesis.seal(Map.of("A", 2L, "new", 1L), "prior-sweep");
        String oldCommand = hypothesis.commandId;
        hypothesis = roundTrip(hypothesis);
        assertEquals(oldCommand, hypothesis.commandId);
        assertTrue(hypothesis.updateGraph(List.of("A", "B"), true));
        assertNull(hypothesis.commandId);
        assertEquals(2, hypothesis.generation);
        assertTrue(hypothesis.updateGraph(List.of("A"), false));
        fill(hypothesis, 500_000);
        assertFalse(hypothesis.ready(900_000));
        assertEquals(1_000_000L, hypothesis.validUntil);
        assertTrue(hypothesis.expire(1_000_000));
        assertEquals(RelinkHypothesis.State.UNRESOLVED_EXPIRED, hypothesis.state);
    }

    @Test public void localVisualBridgeRequiresStrongStableMultiFrameEvidenceAndSurvivesCheckpoint() throws Exception {
        var hypothesis = new RelinkHypothesis("run/relink", 2_000_000);
        hypothesis.updateGraph(List.of("prior"), false);
        assertFalse(hypothesis.recordLocalVisualSupport("prior", .89, .01, 2, "local/ref", 500_000));
        assertFalse(hypothesis.recordLocalVisualSupport("other", .97, .01, 2, "local/ref", 500_000));
        assertTrue(hypothesis.recordLocalVisualSupport("prior", .97, .03, 2, "local/ref", 500_000));
        assertTrue(hypothesis.hasLocalVisualSupport("prior"));
        var restored = roundTrip(hypothesis);
        assertTrue(restored.hasLocalVisualSupport("prior"));
        assertFalse(restored.hasLocalVisualSupport("other"));
    }

    @Test public void phase2BundleFreezesOnlyCausalMeasuredFramesAndSourceSweeps() throws Exception {
        var scene = new Scene();
        for (int i = 1; i <= 5; i++) scene.frame(i, 15, 16);
        var track = scene.latest.tracks().get(0).track();
        var event = new AnomalyEvent("scenario", "run", track.targetId(), 400_000, AnomalyEvent.Type.VISION_ONLY,
                "window", "clip", 400_000L, null, track.revision(), null, null);
        var observations = EvidenceRingBuffer.nodeCache().read(scene.engine.evidenceKey(), track.targetId(), 500_000);
        var input = new ReviewInput("r", "a", event, 800_000, Map.of(), observations);
        var bundle = scene.engine.reviewEvidence(input, 400_000);
        assertFalse(bundle.crops().isEmpty());
        assertTrue(bundle.crops().stream().allMatch(c -> c.eventTimeUs() <= 400_000));
        assertTrue(bundle.radar().stream().allMatch(r -> r.sweepTimeUs() <= 400_000));
        assertEquals(bundle.radar().size(), bundle.radar().stream().map(EvidenceBundle.RadarBinding::sweepId).distinct().count());
        assertEquals(bundle.digest(), roundTrip(bundle).digest());
        assertEquals(bundle.digest(), new com.fasterxml.jackson.databind.ObjectMapper().readValue(
                new com.fasterxml.jackson.databind.ObjectMapper().writeValueAsBytes(bundle), EvidenceBundle.class).digest());
        try {
            bundle.crops().clear();
            fail("Evidence must be immutable");
        } catch (UnsupportedOperationException expected) { }
    }

    @Test public void phase2VersionOrDeadlineRefusalDoesNotTouchActiveRiskEpisodes() throws Exception {
        var scene = new Scene();
        for (int i = 1; i <= 5; i++) scene.frame(i, 15, 16);
        var track = scene.latest.tracks().get(0).track();
        var versions = Map.of(track.canonicalEntityId(), track.entityVersion());
        long now = track.eventTimeUs(), deadline = now + 100_000;
        var trackVersions = Map.of(track.targetId(), track.revision());
        assertFalse(scene.engine.reviewStillCurrent(track.targetId(), "stale_hypothesis", 1, 1, deadline, now, versions, trackVersions));
        assertFalse(scene.engine.reviewStillCurrent(track.targetId(), null, 0, 0, deadline, deadline, versions, trackVersions));
        assertFalse(scene.engine.reviewStillCurrent(track.targetId(), null, 0, 0, deadline, now,
                Map.of(track.canonicalEntityId(), track.entityVersion() + 1), trackVersions));
        var originalRisk = scene.urgent.stream().map(e -> e.alert().riskEpisodeId()).sorted().toList();
        scene.engine = roundTrip(scene.engine);
        scene.frame(6, 15, 16);
        assertEquals(originalRisk, scene.latest.tracks().stream().map(o -> o.snapshot().alert().alertId()).sorted().toList());
        assertEquals(2, scene.urgent.size());
    }

    @Test public void advisorySurvivesMeasurementUpdatesButNotBindingTopologyOrDeadline() throws Exception {
        var scene = new Scene();
        var box = new DetectionBox(30, 0, 170, 100, .99, 0, "ship");
        scene.single(1, 21, 100, List.of(box));
        var tentative = advisory(scene, scene.latest.tracks().get(0).track());
        for (int i = 2; i <= 5; i++) scene.single(i, 21, 100, List.of(box));
        var measured = scene.latest.tracks().get(0).track();
        var current = advisory(scene, measured);
        assertNotNull(measured.canonicalEntityId());
        assertFalse(adviceIsCurrent(scene, tentative, measured.eventTimeUs()));

        scene.engine = roundTrip(scene.engine);
        scene.single(6, 19, 100, List.of(box));
        assertTrue(scene.latest.tracks().get(0).track().revision() > measured.revision());
        assertTrue(adviceIsCurrent(scene, current, 600_000));
        assertFalse(adviceIsCurrent(scene, current, current.validUntilUs()));

        var newPeer = new DetectionBox(108, 0, 248, 100, .99, 0, "ship");
        scene.single(7, 19, 100, List.of(box, newPeer));
        assertEquals(2, advisory(scene, scene.latest.tracks().get(0).track()).advisoryTopology().size());
        assertFalse(adviceIsCurrent(scene, current, 700_000));
        var withPeer = advisory(scene, scene.latest.tracks().get(0).track());
        for (int i = 8; i <= 40; i++) scene.vision(i, List.of());
        assertFalse(adviceIsCurrent(scene, withPeer, 4_000_000));
    }

    private static EvidenceBundle advisory(Scene scene, TrackState track) {
        var event = new AnomalyEvent("scenario", "run", track.targetId(), track.eventTimeUs(), AnomalyEvent.Type.VISION_ONLY,
                "window", "clip", track.eventTimeUs(), null, track.revision(), null, null);
        var input = new ReviewInput("r", "a", event, track.eventTimeUs() + 5_000_000, Map.of(), List.of());
        return scene.engine.reviewEvidence(input, track.eventTimeUs());
    }

    private static boolean adviceIsCurrent(Scene scene, EvidenceBundle bundle, long now) {
        return scene.engine.advisoryStillCurrent(bundle.targetId(), null, bundle.validUntilUs(), now, bundle.advisoryTopology());
    }

    @Test public void reusedObservationsDoNotMatureAnIsolatedWindow() {
        var hypothesis = new RelinkHypothesis("isolated", 1_000_000);
        hypothesis.updateGraph(List.of("A"), false);
        for (long t = 0; t < 400_000; t += 10_000) hypothesis.record(t, t, 0L);
        assertFalse(hypothesis.ready(400_000));
        assertTrue(hypothesis.expire(1_000_000));
    }

    @Test public void tentativeTrackletsHaveNoFormalProjectionIdentityOrPublicLabel() {
        var registry = new EntityRegistry("scenario", "run", 4);
        registry.register("track/a", 0);
        String asOf = registry.projectedId("track/a");
        assertNull(asOf);
        assertNull(registry.resolve("track/a"));
        assertNull(registry.publicLabel("track/a"));
        registry.retire("track/a");
        registry.register("track/b", 1);
        String confirmed = registry.confirm("track/b", null);
        assertEquals(confirmed, registry.projectedId("track/b"));
        assertEquals("船 #1", registry.publicLabel("track/b"));
    }

    @Test public void distinctFreshSweepsAfterCheckpointAloneCanClearAnEpisode() throws Exception {
        var config = new FusionConfig();
        config.clearConsecutiveSweeps = 2;
        var machine = new CloseRangeAlertStateMachine(config, "run/track/one");
        assertEquals(CloseRangeAlertStateMachine.Transition.ACTIVE, machine.observe(10L, cluster(10, 18)));
        String activeId = machine.alertId();
        assertEquals(CloseRangeAlertStateMachine.Transition.NONE, machine.observe(20L, cluster(20, 26)));
        machine = roundTrip(machine);
        assertEquals(activeId, machine.alertId());
        assertEquals(CloseRangeAlertStateMachine.Transition.NONE, machine.observe(20L, cluster(20, 26)));
        assertEquals(CloseRangeAlertStateMachine.Transition.NONE, machine.observe(15L, cluster(15, 17)));
        assertTrue(machine.active());
        assertEquals(CloseRangeAlertStateMachine.Transition.CLEARED, machine.observe(30L, cluster(30, 26)));
        assertEquals(activeId, machine.alertId());
    }

    @Test public void sameFrameRiskBearingShipsAreHardCannotLink() throws Exception {
        var scene = new Scene();
        for (int i = 1; i <= 5; i++) scene.frame(i, 15, 16);
        assertEquals(2, scene.urgent.size());
        assertEquals(2, scene.provisionalRisks.size());
        assertTrue(scene.provisionalRisks.toString(), scene.provisionalRisks.stream().allMatch(u -> u.eventTimeUs() == 100_000
                && u.track().trackPhase() == cn.ship716.nav.contract.EntityIdentity.TrackPhase.TENTATIVE
                && u.track().canonicalEntityId() == null && u.entityVersion() == 0));
        assertEquals(scene.provisionalRisks.stream().map(u -> u.alert().riskEpisodeId()).toList(),
                scene.urgent.stream().map(u -> u.alert().riskEpisodeId()).toList());
        var before = scene.latest;
        var a = before.tracks().get(0).track();
        var b = before.tracks().get(1).track();
        assertNotEquals(a.canonicalEntityId(), b.canonicalEntityId());
        var versions = Map.of(a.canonicalEntityId(), a.entityVersion(), b.canonicalEntityId(), b.entityVersion());
        var scope = new RevisionCommand.RevisionScope(RevisionCommand.MERGE_ENTITY,
                List.of(a.canonicalEntityId(), b.canonicalEntityId()), List.of(), null, null);
        var command = new RevisionCommand("scenario", "run", a.targetId(), a.revision(), before.eventTimeUs(),
                RevisionCommand.MERGE_ENTITY, null, "clip", "command", b.targetId(), null, null, null,
                "revision", scope, null, null, .99, versions, null, List.of(), "p1", null);
        var receipt = scene.engine.submit(command, scene);
        assertEquals(RevisionReceipt.REJECTED, receipt.status());
        assertEquals("cannot_link", receipt.reason());
        assertTrue(scene.updates.stream().noneMatch(u -> u.commit() != null));
        assertNotEquals(before.tracks().get(0).track().canonicalEntityId(), before.tracks().get(1).track().canonicalEntityId());
        scene.engine = roundTrip(scene.engine);
        scene.engine.submit(command, scene);
        assertEquals(0, scene.updates.stream().filter(u -> u.commit() != null).count());
        scene.frame(6, 16, 17);
        assertEquals(2, scene.urgent.size());
        assertEquals(2, scene.latest.tracks().stream().map(row -> row.track().canonicalEntityId()).distinct().count());
    }

    @Test public void checkpointReplayPreservesSameFrameCannotLinkRejection() throws Exception {
        var scene = new Scene();
        for (int i = 1; i <= 5; i++) scene.frame(i, 15, 16);
        var beforeCommit = roundTrip(scene.engine);
        var a = scene.latest.tracks().get(0).track();
        var b = scene.latest.tracks().get(1).track();
        var versions = Map.of(a.canonicalEntityId(), a.entityVersion(), b.canonicalEntityId(), b.entityVersion());
        var scope = new RevisionCommand.RevisionScope(RevisionCommand.MERGE_ENTITY,
                List.of(a.canonicalEntityId(), b.canonicalEntityId()), List.of(), null, null);
        var merge = new RevisionCommand("scenario", "run", a.targetId(), a.revision(), a.eventTimeUs(),
                RevisionCommand.MERGE_ENTITY, null, "clip", "joint-commit", b.targetId(), null, null, null,
                "joint-commit", scope, null, null, .99, versions, null, List.of(), "p1", null);
        assertEquals(RevisionReceipt.REJECTED, scene.engine.submit(merge, scene).status());
        assertEquals("cannot_link", scene.engine.submit(merge, scene).reason());
        var afterCommit = roundTrip(scene.engine);
        scene.engine = roundTrip(beforeCommit);
        scene.updates.clear();
        assertEquals("cannot_link", scene.engine.submit(merge, scene).reason());
        scene.engine = afterCommit;
        scene.updates.clear();
        assertEquals(RevisionReceipt.REJECTED, scene.engine.submit(merge, scene).status());
        assertTrue(scene.updates.stream().noneMatch(u -> u.commit() != null));
    }

    @Test public void exclusiveNearReturnRaisesBeforeFrameWithoutRebindingFarTrack() throws Exception {
        var scene = new Scene();
        var boxes = List.of(new DetectionBox(30, 0, 170, 100, .99, 0, "ship"));
        for (int frame = 1; frame <= 5; frame++) scene.single(frame, 36, 100, boxes);
        var before = scene.latest.tracks().get(0).track();
        assertTrue(scene.urgent.isEmpty());
        long time = 600_000;
        var points = new ArrayList<RadarPoint>();
        for (int j = 0; j < 3; j++) {
            points.add(new RadarPoint(time, 36 + j * .1, 0, 0, 0, 0, 20, 0, 0, 0, 100, 50, true));
            points.add(new RadarPoint(time, 18 + j * .1, 0, 0, 0, 0, 20, 0, 0, 0, 140, 50, true));
        }
        scene.engine = roundTrip(scene.engine);
        var sweep = NavInputEvent.radar(new RadarSweepEvent("scenario", "run", "clip", time, time, points));
        scene.engine.accept(sweep, null, scene);
        assertEquals(1, scene.urgent.size());
        var warning = scene.urgent.get(0);
        assertEquals(time, warning.emittedAtUs());
        assertEquals(before.targetId(), warning.targetId());
        assertTrue(warning.alert().rangeM() < 20);
        scene.engine.accept(sweep, null, scene);
        scene.vision(6, boxes);
        var after = scene.latest.tracks().get(0);
        assertEquals(1, scene.urgent.size());
        assertEquals(warning.alert().riskEpisodeId(), after.snapshot().alert().alertId());
        assertEquals(before.canonicalEntityId(), after.track().canonicalEntityId());
        assertTrue(after.cluster().rangeM() > 35);
    }

    @Test public void isolatedNewVesselWithoutRadarBridgeExpiresWithoutMerging() throws Exception {
        var scene = new Scene();
        var box = List.of(new DetectionBox(30, 0, 170, 100, .99, 0, "ship"));
        for (int i = 1; i <= 6; i++) scene.vision(i, box);
        String old = scene.latest.tracks().get(0).track().canonicalEntityId();
        for (int i = 7; i <= 12; i++) scene.vision(i, List.of());
        scene.vision(13, box);
        var pending = scene.latest.tracks().get(0);
        assertNull(pending.track().canonicalEntityId());
        assertNull(pending.snapshot().identity().canonicalEntityId());
        assertNull(pending.snapshot().identity().publicLabel());
        for (int i = 14; i <= 400; i++) scene.vision(i, box);
        assertTrue(scene.updates.stream().anyMatch(u -> u.decisionAudit() != null
                && "RELINK_HYPOTHESIS".equals(u.decisionAudit().stage())
                && "UNRESOLVED_EXPIRED".equals(u.decisionAudit().outcome())));
        var independent = scene.latest.tracks().get(0).track();
        assertNotNull(independent.canonicalEntityId());
        assertNotEquals(old, independent.canonicalEntityId());
        assertTrue(scene.updates.stream().noneMatch(u -> u.identityChange() != null));
    }

    @Test public void expiredRelinkDoesNotPoisonANewIndependentlyObservedWindow() throws Exception {
        var scene = new Scene();
        var first = List.of(new DetectionBox(80, 30, 120, 70, .99, 0, "ship"));
        var second = List.of(new DetectionBox(174, 30, 214, 70, .99, 0, "ship"));
        var third = List.of(new DetectionBox(268, 30, 308, 70, .99, 0, "ship"));
        for (int i = 1; i <= 6; i++) scene.vision(i, first);
        String firstTracklet = scene.latest.tracks().get(0).track().targetId();
        for (int i = 7; i <= 12; i++) scene.vision(i, List.of());
        for (int i = 13; i <= 400; i++) scene.single(i, 15, 194, second);
        assertTrue(scene.updates.stream().anyMatch(update -> update.decisionAudit() != null
                && "UNRESOLVED_EXPIRED".equals(update.decisionAudit().outcome())));
        var independentlyObserved = scene.latest.tracks().get(0).track();
        var independentlyConfirmed = independentlyObserved.canonicalEntityId();
        assertNotNull(independentlyConfirmed);
        scene.single(401, 15, 194, List.of());
        for (int i = 402; i <= 412; i++) scene.single(i, 15, 288, third);
        var commits = scene.updates.stream().filter(update -> update.commit() != null).toList();
        assertTrue(commits.isEmpty());
        var thirdTrack = scene.latest.tracks().get(0).track();
        assertEquals(independentlyConfirmed, thirdTrack.canonicalEntityId());
        assertFalse(scene.engine.candidatesFor(thirdTrack.targetId()).containsKey(firstTracklet));
    }

    @Test public void independentlyObservedWindowSurvivesADropoutThatClearsTheVisualStreak() throws Exception {
        var scene = new Scene();
        var first = List.of(new DetectionBox(80, 30, 120, 70, .99, 0, "ship"));
        var second = List.of(new DetectionBox(174, 30, 214, 70, .99, 0, "ship"));
        var third = List.of(new DetectionBox(268, 30, 308, 70, .99, 0, "ship"));
        for (int i = 1; i <= 6; i++) scene.vision(i, first);
        for (int i = 7; i <= 12; i++) scene.vision(i, List.of());
        for (int i = 13; i <= 400; i++) scene.single(i, 15, 194, second);
        assertTrue(scene.updates.stream().anyMatch(update -> update.decisionAudit() != null
                && "UNRESOLVED_EXPIRED".equals(update.decisionAudit().outcome())));
        int auditStart = scene.updates.size();
        for (int i = 401; i <= 406; i++) scene.vision(i, List.of());
        for (int i = 407; i <= 416; i++) scene.single(i, 15, 288, third);
        var audits = scene.updates.subList(auditStart, scene.updates.size()).stream()
                .map(update -> update.decisionAudit()).filter(java.util.Objects::nonNull).toList();
        assertTrue(audits.toString(), audits.stream().anyMatch(audit -> "COLLECTING".equals(audit.outcome())));
        assertFalse(audits.toString(), audits.stream().anyMatch(audit -> "inherited_deadline".equals(audit.reasonCode())));
    }

    @Test public void isolatedMovingFragmentsCommitFromSeparatedVisualAnchorsWithoutRadar() throws Exception {
        var config = new FusionConfig();
        config.trackletCoastUs = 250_000;
        var scene = new Scene(config);
        for (int step = 1; step <= 8; step++) scene.vision(step, List.of(movingBox(step)));
        String predecessor = scene.latest.tracks().get(0).track().canonicalEntityId();
        assertNotNull(predecessor);
        for (int step = 9; step <= 14; step++) scene.vision(step, List.of());
        scene.vision(15, List.of(movingBox(15)));
        var birth = scene.latest.tracks().get(0);
        assertNull(birth.track().canonicalEntityId());
        assertNull(birth.snapshot().identity().canonicalEntityId());
        for (int step = 16; step <= 24; step++) scene.vision(step, List.of(movingBox(step)));
        var commits = scene.updates.stream().filter(e -> e.commit() != null).toList();
        assertTrue(commits.isEmpty());
        assertNotEquals(predecessor, scene.latest.tracks().get(0).track().canonicalEntityId());
        assertTrue(scene.anomalies.stream().anyMatch(event -> event.type() == AnomalyEvent.Type.OCCLUSION_RELINK));
    }

    @Test public void physicallyCompatibleVisualTrackCannotOverrideOppositeRadarEvidence() throws Exception {
        var config = new FusionConfig();
        config.trackletCoastUs = 250_000;
        var scene = new Scene(config);
        for (int step = 1; step <= 8; step++)
            scene.single(step, 25, 100 + step * 10, List.of(movingBox(step)));
        for (int step = 9; step <= 14; step++) scene.vision(step, List.of());
        for (int step = 15; step <= 25; step++)
            scene.single(step, 39, 100 + step * 10, List.of(movingBox(step)));
        assertTrue(scene.updates.stream().anyMatch(u -> u.decisionAudit() != null
                && "visual_bridge_radar_contradiction".equals(u.decisionAudit().reasonCode())));
        assertTrue(scene.updates.stream().noneMatch(u -> u.commit() != null));
    }

    private static DetectionBox movingBox(int step) {
        double x = 100 + step * 10;
        return new DetectionBox(x - 22, 30, x + 22, 70, .99, 0, "ship");
    }

    @Test public void briefRadarSupportedTranslationKeepsTheExistingIdentity() throws Exception {
        var scene = new Scene();
        var old = List.of(new DetectionBox(80, 30, 120, 70, .99, 0, "ship"));
        var successor = List.of(new DetectionBox(174, 30, 214, 70, .99, 0, "ship"));
        for (int i = 1; i <= 6; i++) scene.single(i, 15, 100, old);
        String canonical = scene.latest.tracks().get(0).track().canonicalEntityId();
        scene.single(7, 15, 100, List.of());
        scene.single(8, 15, 194, successor);
        var birth = scene.latest.tracks().stream().filter(o -> o.snapshot().measuredBox() != null).findFirst().orElseThrow();
        assertEquals(canonical, birth.track().canonicalEntityId());
        for (int i = 9; i <= 18; i++) scene.single(i, 15, 194, successor);
        assertTrue(scene.updates.stream().noneMatch(update -> update.commit() != null));
        assertEquals(canonical, scene.latest.tracks().get(0).track().canonicalEntityId());
    }

    @Test public void crossingDisambiguationNeverAutoMergesWithoutAnAgentCommand() throws Exception {
        var config = new FusionConfig();
        config.maxCoastFrames = 0;
        var scene = new Scene(config);
        var oldBox = new DetectionBox(50, 30, 150, 70, .99, 0, "ship");
        for (int i = 1; i <= 6; i++) scene.single(i, 15, 100, List.of(oldBox));
        String old = scene.latest.tracks().get(0).track().canonicalEntityId();
        scene.vision(7, List.of());
        var successor = new DetectionBox(90, 30, 190, 70, .99, 0, "ship");
        for (int i = 8; i <= 20; i++) {
            int left = 110 + (i - 8) * 20;
            var competitor = new DetectionBox(left, 30, left + 100, 70, .99, 0, "ship");
            long time = i * 100_000L;
            var points = new ArrayList<RadarPoint>();
            for (int j = 0; j < 3; j++) {
                points.add(new RadarPoint(time, 15 + j * .1, 0, 0, 0, 0, 20, 0, 0, 0, 100, 50, true));
                points.add(new RadarPoint(time, 35 + j * .1, 0, 0, 0, 0, 20, 0, 0, 0, left + 95, 50, true));
            }
            scene.engine.accept(NavInputEvent.radar(new RadarSweepEvent("scenario", "run", "clip", time, time, points)),
                    null, scene);
            scene.vision(i, List.of(successor, competitor));
            if (i <= 11) assertTrue(scene.updates.stream().noneMatch(u -> u.commit() != null));
        }
        assertTrue(scene.updates.stream().noneMatch(update -> update.commit() != null));
        assertTrue(scene.anomalies.stream().anyMatch(event -> event.type() == AnomalyEvent.Type.OCCLUSION_RELINK));
        assertEquals(2, scene.latest.tracks().stream().map(t -> t.track().canonicalEntityId()).distinct().count());
    }

    @Test public void measuredFastMotionSurvivesAConflictingRadarProjectionInASeparateLane() throws Exception {
        var scene = new Scene();
        String original = fastImageLane(scene);
        var next = new DetectionBox(100, 170, 580, 210, .99, 0, "ship");
        var neighbor = new DetectionBox(800, 170, 950, 210, .99, 0, "ship");
        movingFrame(scene, 10, List.of(next, neighbor), 550);
        var tracked = scene.latest.tracks().stream().filter(o -> next.equals(o.bbox())).findFirst().orElseThrow();
        assertEquals(original, tracked.track().targetId());
        assertEquals("CROSS_MODAL_CONFLICT", tracked.track().modalityState().name());
        assertEquals(Long.valueOf(9 * 42_000L), tracked.track().lastRadarUs());
        assertTrue(scene.updates.stream().noneMatch(u -> u.commit() != null));
    }

    @Test public void measuredFastMotionCannotClaimTwoIntersectingCandidates() throws Exception {
        var scene = new Scene();
        String original = fastImageLane(scene);
        var next = new DetectionBox(100, 170, 580, 210, .99, 0, "ship");
        var rival = new DetectionBox(108, 172, 568, 211, .99, 0, "ship");
        movingFrame(scene, 10, List.of(next, rival), 550);
        assertTrue(scene.latest.tracks().stream().noneMatch(o -> original.equals(o.track().targetId())
                && o.track().missedFrames() == 0));
        assertTrue(scene.updates.stream().noneMatch(u -> u.commit() != null));
    }

    private static String fastImageLane(Scene scene) throws Exception {
        // Scale-normalized, accelerating image displacement as seen in train/109.
        int[] top = {100, 100, 100, 100, 100, 100, 100, 119, 143};
        for (int n = 1; n <= top.length; n++) {
            var moving = new DetectionBox(100, top[n - 1], 580, top[n - 1] + 40, .99, 0, "ship");
            var neighbor = new DetectionBox(800, 170, 950, 210, .99, 0, "ship");
            movingFrame(scene, n, List.of(moving, neighbor), 120);
        }
        return scene.latest.tracks().stream().filter(o -> o.bbox().x1() == 100 && o.track().missedFrames() == 0)
                .findFirst().orElseThrow().track().targetId();
    }

    private static void movingFrame(Scene scene, int n, List<DetectionBox> boxes, int radarX) throws Exception {
        long time = n * 42_000L;
        int radarY = (int) ((boxes.get(0).y1() + boxes.get(0).y2()) / 2);
        var points = new ArrayList<RadarPoint>();
        for (int k = 0; k < 3; k++) points.add(new RadarPoint(time, 60 + k * .1, 0, 0, 0, 0,
                20, 0, 0, 0, radarX, radarY, true));
        scene.engine.accept(NavInputEvent.radar(new RadarSweepEvent("scenario", "run", "clip", time, time, points)), null, scene);
        var image = new ImageFrameEvent("scenario", "run", "clip", time, time, "cpu.jpg", n);
        scene.engine.accept(NavInputEvent.image(image, false),
                new DetectionResult("scenario", "run", time, time, boxes, 0, "ok", "l1"), scene);
    }

    private static final class Scene implements FusionEngine.Outputs {
        FusionEngine engine;
        final List<FastSinkEvent> urgent = new ArrayList<>();
        final List<FastSinkEvent> provisionalRisks = new ArrayList<>();
        final List<SlowSinkEvent> updates = new ArrayList<>();
        final List<AnomalyEvent> anomalies = new ArrayList<>();
        FrameTracks latest;

        Scene() { this(new FusionConfig()); }

        Scene(FusionConfig config) {
            config.pairingWindowUs = config.outOfOrderUs = 0;
            config.idleUs = 50_000;
            engine = new FusionEngine(config, "scenario", "run", "clip", 0);
        }

        void frame(int n, double one, double two) throws Exception {
            long time = n * 100_000L;
            var points = new ArrayList<RadarPoint>();
            for (int i = 0; i < 3; i++) {
                points.add(new RadarPoint(time, one + i * .1, 0, 0, 0, 0, 20, 0, 0, 0, 100, 50, true));
                points.add(new RadarPoint(time, two + i * .1, 0, 0, 0, 0, 20, 0, 0, 0, 500, 50, true));
            }
            engine.accept(NavInputEvent.radar(new RadarSweepEvent("scenario", "run", "clip", time, time, points)), null, this);
            var boxes = List.of(new DetectionBox(30, 0, 170, 100, .99, 0, "ship"),
                    new DetectionBox(430, 0, 570, 100, .99, 0, "ship"));
            vision(n, boxes);
        }

        void single(int n, double range, int pixel, List<DetectionBox> boxes) throws Exception {
            long time = n * 100_000L;
            var points = new ArrayList<RadarPoint>();
            for (int i = 0; i < 3; i++) points.add(new RadarPoint(time, range + i * .1, 0, 0, 0, 0,
                    20, 0, 0, 0, pixel, 50, true));
            engine.accept(NavInputEvent.radar(new RadarSweepEvent("scenario", "run", "clip", time, time, points)), null, this);
            vision(n, boxes);
        }

        void vision(int n, List<DetectionBox> boxes) throws Exception {
            long time = n * 100_000L;
            var frame = new ImageFrameEvent("scenario", "run", "clip", time, time, "cpu.jpg", n);
            engine.accept(NavInputEvent.image(frame, false),
                    new DetectionResult("scenario", "run", time, time, boxes, 0, "ok", "l1"), this);
        }

        public void urgent(FastSinkEvent event) { urgent.add(event); }
        public void provisionalRisk(FastSinkEvent event) { provisionalRisks.add(event); }
        public void tracks(FrameTracks event) { latest = event; }
        public void anomaly(AnomalyEvent event) { anomalies.add(event); }
        public void relinkReview(AnomalyEvent event) { anomalies.add(event); }
        public void update(SlowSinkEvent event) { updates.add(event); }
    }

    private static void fill(RelinkHypothesis hypothesis, long start) {
        for (int i = 0; i < 5; i++) {
            long time = start + i * 100_000L;
            hypothesis.record(time, time, time);
        }
    }

    private static RadarBoxClusterer.Cluster cluster(long sweep, double range) {
        return new RadarBoxClusterer.Cluster(sweep, range, 4, .3, 0., 0., 50., 50.);
    }

    @SuppressWarnings("unchecked")
    private static <T> T roundTrip(T value) throws Exception {
        var bytes = new ByteArrayOutputStream();
        try (var output = new ObjectOutputStream(bytes)) { output.writeObject(value); }
        try (var input = new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            return (T) input.readObject();
        }
    }
}
