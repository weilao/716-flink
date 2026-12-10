package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.*;
import cn.ship716.nav.replay.NavInputEvent;
import org.junit.Test;
import java.io.*;
import java.util.*;

import static org.junit.Assert.*;

public class FusionEngineContinuityTest {
    private static final double EPS = 1e-8;
    private static final DetectionBox BOAT = box(0, 200, 0);

    @Test public void coverageSeparatesIdentityImageGeometryAndRadarFreshness() throws Exception {
        var scene = new Scene("observation_matrix");
        var returns = returns(17.2, 50, 0, 3);
        FrameTracks.Observation both = null;
        for (int i = 0; i < 5; i++) both = scene.frame(200_000, List.of(BOAT), returns);
        assertCoverage(both, true, true, TrackLifecycle.TRACKED);
        var radarOnly = scene.frame(200_000, List.of(), returns);
        assertCoverage(radarOnly, false, true, TrackLifecycle.TRACKED);
        assertTrue(radarOnly.track().missedFrames() > 0);
        var neither = scene.frame(200_000, List.of(), List.of());
        assertCoverage(neither, false, false, TrackLifecycle.COASTING);
        assertTrue(neither.snapshot().covariance().positionX() > radarOnly.snapshot().covariance().positionX());
        var visionOnly = scene.frame(200_000, List.of(BOAT), List.of());
        assertCoverage(visionOnly, true, false, TrackLifecycle.TRACKED);
        for (var row : List.of(radarOnly, neither, visionOnly)) {
            assertEquals(both.snapshot().identity().canonicalEntityId(), row.snapshot().identity().canonicalEntityId());
            assertEquals(EntityIdentity.TrackPhase.CONFIRMED, row.snapshot().identity().phase());
        }
        var mapper = new com.fasterxml.jackson.databind.ObjectMapper();
        var roundTrip = mapper.readValue(mapper.writeValueAsBytes(visionOnly.snapshot()), TrackSnapshot.class);
        assertEquals(visionOnly.snapshot(), roundTrip);
    }

    private static void assertCoverage(FrameTracks.Observation observation, boolean vision, boolean radar,
                                       TrackLifecycle lifecycle) {
        var snapshot = observation.snapshot();
        assertEquals(lifecycle, snapshot.lifecycle());
        assertEquals(vision, snapshot.coverage().vision().usable());
        assertEquals(radar, snapshot.coverage().radar().usable());
        assertEquals(vision, snapshot.measuredBox() != null);
        assertNotNull(snapshot.predictedBox());
        assertEquals(observation.track(), snapshot.legacy());
    }

    @Test public void clip012RejectsDenserShoreClutterAndClearsOnGradualDeparture() throws Exception {
        var scene = new Scene("02_clip012");
        var control = new Scene("02_clip012_no_clutter");
        String id = null;
        for (int i = 0; i < 15; i++) {
            var boat = returns(17.2, 50, 0, 3);
            var row = scene.frame(400_000, List.of(BOAT), both(boat, returns(56.45, 100, 0, 4)));
            var reference = control.frame(400_000, List.of(BOAT), boat);
            if (i == 0) id = row.track().targetId();
            assertEquals(id, row.track().targetId());
            assertEquals("valid", row.radarStatus());
            assertEquals(17.2, row.cluster().rangeM(), EPS);
            assertEquals(reference.track().rangeM(), row.track().rangeM(), EPS);
            assertEquals(17.2, row.track().rangeM(), EPS);
        }
        assertEquals(1, scene.urgent.size());
        assertEquals(0, scene.clears());
        for (int i = 0; i < 3; i++) {
            var row = scene.frame(400_000, List.of(BOAT), returns(56.45, 100, 0, 4));
            var reference = control.frame(400_000, List.of(BOAT), List.of());
            assertEquals(id, row.track().targetId());
            assertEquals("range_jump_conflict", row.radarStatus());
            assertEquals(56.45, row.cluster().rangeM(), EPS); // Visible diagnostically, not assimilated.
            assertEquals(reference.track().rangeM(), row.track().rangeM(), EPS);
            assertEquals(reference.track().radialVelocityMps(), row.track().radialVelocityMps(), EPS);
        }
        assertEquals(1, scene.urgent.size());
        assertEquals(0, scene.clears());
        for (double range : new double[]{17, 20, 23, 26, 31, 34, 37, 40}) {
            var row = scene.frame(400_000, List.of(BOAT), returns(range, 50, 7.5, 3));
            assertEquals(id, row.track().targetId());
            assertEquals("valid", row.radarStatus());
            assertEquals(range, row.cluster().rangeM(), EPS);
            assertEquals(range == 40 ? 1 : 0, scene.clears());
        }
        assertEquals(1, scene.urgent.size());
    }

    @Test public void rejectedSweepsResetRatherThanAdvanceAnExistingClearStreak() throws Exception {
        var s = new Scene("clear_streak");
        s.config.clearConsecutiveSweeps = 3;
        for (int r : new int[]{17, 20, 23, 26, 29}) s.frame(400_000, List.of(BOAT), returns(r, 50, 7.5, 3));
        for (int i = 0; i < 3; i++) {
            assertEquals("range_jump_conflict", s.frame(400_000, List.of(BOAT), returns(56.45, 50, 0, 4)).radarStatus());
            assertEquals(0, s.clears());
        }
        for (int r : new int[]{32, 35, 38}) {
            s.frame(400_000, List.of(BOAT), returns(r, 50, 7.5, 3));
            assertEquals(r == 38 ? 1 : 0, s.clears());
        }
    }

    @Test public void clip010AndClip026ProjectionConflictDoesNotCloneTheTrack() throws Exception {
        for (String clip : List.of("01_clip010", "09_clip026")) {
            var s = new Scene(clip);
            s.config.radarProjectionGatePx = 40;
            s.config.centerGatePx = 30;
            String original = s.frame(200_000, List.of(BOAT), returns(17.2, 15, 0, 3)).track().targetId();
            // IoU 0.46 and a width ratio below 0.6: the old shape and centre gates both reject this pair.
            for (int i = 0; i < 3; i++) {
                var row = s.frame(200_000, List.of(box(0, 92, 0)), returns(17.2, 85, 0, 3));
                assertEquals(original, row.track().targetId());
                assertEquals(0, row.track().missedFrames());
                assertEquals("projection_conflict", row.radarStatus());
                assertEquals(17.2, row.track().rangeM(), EPS);
            }
        }
    }

    @Test public void overlappingCoastKeepsIndependentVesselAndAbstainsBetweenOverlappingFragments() throws Exception {
        var s = new Scene("coast_and_two_ships");
        s.push(200_000, List.of(BOAT, box(10, 210, 0), box(400, 600, 0)), List.of());
        var ids = s.latest().stream().map(row -> row.track().targetId()).toList();
        assertEquals(3, ids.size());
        s.push(200_000, List.of(BOAT, box(400, 600, 0)), List.of());
        var far = s.latest().stream().filter(row -> Math.abs(row.track().centerX() - 500) < 1).findFirst().orElseThrow();
        var near = s.latest().stream().filter(row -> Math.abs(row.track().centerX() - 100) < 1).findFirst().orElseThrow();
        assertEquals(ids.get(2), far.track().targetId());
        assertFalse(Set.of(ids.get(0), ids.get(1)).contains(near.track().targetId()));
        assertTrue(s.latest().stream().allMatch(row -> row.track().missedFrames() == 0));
    }

    @Test public void relaxedReconnectRequiresAShortUnambiguousOverlap() throws Exception {
        var s = new Scene("single_short_coast");
        s.config.centerGatePx = 10;
        var original = s.frame(200_000, List.of(BOAT), List.of()).track().targetId();
        s.push(200_000, List.of(), List.of());
        assertEquals(original, s.frame(200_000, List.of(box(20, 220, 0)), List.of()).track().targetId());
        var ambiguous = new Scene("ambiguous_short_coast");
        ambiguous.config.centerGatePx = 10;
        original = ambiguous.frame(200_000, List.of(BOAT), List.of()).track().targetId();
        ambiguous.push(200_000, List.of(), List.of());
        ambiguous.push(200_000, List.of(box(20, 220, 0), box(-20, 180, 0)), List.of());
        assertEquals(2, ambiguous.latest().size());
        for (var row : ambiguous.latest()) assertNotEquals(original, row.track().targetId());
    }

    @Test public void realOcclusionRetiresOldTrackAndProposesRelinkForLowIouReturn() throws Exception {
        var s = new Scene("real_occlusion");
        s.config.maxCoastFrames = 2;
        s.config.admissionMinObservations = 2;
        s.config.admissionMinDurationUs = 200_000;
        FrameTracks.Observation first = null;
        for (int i = 0; i < 3; i++) first = s.frame(200_000, List.of(BOAT), List.of());
        var previous = first.track();
        for (int i = 0; i < 9; i++) s.push(200_000, List.of(), List.of());
        assertTrue(s.latest().isEmpty());
        var next = s.frame(200_000, List.of(box(160, 360, 0)), List.of()).track(); // IoU 1/9.
        assertNotEquals(previous.targetId(), next.targetId());
        s.frame(200_000, List.of(box(160, 360, 0)), List.of());
        var relinks = s.anomalies.stream().filter(a -> a.type() == AnomalyEvent.Type.OCCLUSION_RELINK).toList();
        assertEquals(1, relinks.size());
        assertEquals(next.targetId(), relinks.get(0).targetId());
        assertEquals(previous.targetId(), relinks.get(0).candidateTrackId());
    }

    @Test public void javaSerializationRestoresConfigTrackKalmanAndBufferedEngineState() throws Exception {
        var s = new Scene("serialization");
        s.config.centerGatePx = 112;
        assertEquals(112, copy(s.config).centerGatePx, EPS);
        var previous = s.frame(200_000, List.of(BOAT), returns(17.2, 50, 0, 3)).track();
        var field = FusionEngine.class.getDeclaredField("live");
        field.setAccessible(true);
        Object track = ((Map<?, ?>) field.get(s.engine)).get(previous.targetId());
        Object restoredTrack = copy(track);
        assertNotSame(track, restoredTrack);
        var radialField = track.getClass().getDeclaredField("filter");
        radialField.setAccessible(true);
        var restoredFilter = copy((ConstantVelocityKalmanFilter) radialField.get(restoredTrack));
        assertEquals(17.2, restoredFilter.rangeM(), EPS);
        s.config.pairingWindowUs = 10_000;
        s.push(200_000, List.of(BOAT), returns(17.3, 50, 0, 3));
        assertEquals(1, s.frames.size());
        s.engine = copy(s.engine);
        s.engine.finish(s.time + 10_000, s);
        var after = s.latest().get(0).track();
        assertEquals(previous.targetId(), after.targetId());
        assertEquals(previous.age() + 1, after.age());
        assertEquals(17.3, s.latest().get(0).cluster().rangeM(), EPS);
        assertEquals(1, s.urgent.size());
    }

    @Test public void committedMergePreservesEntityAndActiveAlertAcrossTrackletRotation() throws Exception {
        var scene = new Scene("committed_reappearance");
        scene.config.maxCoastFrames = 1;
        scene.config.admissionMinObservations = 2;
        scene.config.admissionMinDurationUs = 200_000;
        var initialRadar = returns(16, 130, 0, 3);
        TrackState original = scene.frame(200_000, List.of(BOAT), initialRadar).track();
        for (int i = 0; i < 3; i++) original = scene.frame(200_000, List.of(BOAT), initialRadar).track();
        assertEquals(1, scene.urgent.size());
        var opened = scene.urgent.get(0).alert();
        assertTrue(opened.active());
        assertEquals(original.canonicalEntityId(), opened.canonicalEntityId());

        scene.push(200_000, List.of(), initialRadar);
        assertEquals(original.targetId(), scene.latest().get(0).track().targetId());
        scene.push(200_000, List.of(), List.of());
        assertTrue(scene.latest().isEmpty());
        var moved = box(160, 360, 0);
        var first = scene.frame(200_000, List.of(moved), List.of()).track();
        assertNotEquals(original.targetId(), first.targetId());
        assertEquals(Set.of(original.targetId()), scene.engine.candidatesFor(first.targetId()).keySet());
        var returned = scene.frame(200_000, List.of(moved), List.of()).track();
        assertEquals(first.targetId(), returned.targetId());
        assertNotNull(returned.canonicalEntityId());
        assertNotEquals(original.canonicalEntityId(), returned.canonicalEntityId());

        String survivor = original.canonicalEntityId();
        var command = authoritativeMerge(scene, returned, original.targetId());
        var receipt = scene.engine.submit(command, scene);
        assertEquals(receipt.reason(), RevisionReceipt.APPLIED, receipt.status());
        assertEquals(List.of(survivor), receipt.canonicalEntityIds());
        for (int i = 0; i < 4; i++) {
            var observed = scene.frame(200_000, List.of(moved), returns(16, 170, 0, 3));
            assertEquals(returned.targetId(), observed.track().targetId());
            assertEquals(survivor, observed.track().canonicalEntityId());
            assertEquals(receipt.afterVersions().get(survivor).longValue(), observed.track().entityVersion());
            assertTrue(EvidenceRingBuffer.nodeCache().read(scene.engine.evidenceKey(), returned.targetId(), scene.time)
                    .stream().anyMatch(e -> e.track().eventTimeUs() == scene.time && e.activeRedAlert()));
        }
        var continuedAlert = scene.updates.stream().map(SlowSinkEvent::alert).filter(Objects::nonNull)
                .filter(a -> returned.targetId().equals(a.targetId())).reduce((a, b) -> b).orElseThrow();
        assertEquals(opened.alertId(), continuedAlert.alertId());
        assertTrue(continuedAlert.active());
        assertEquals(1, scene.urgent.size());
        assertTrue(scene.updates.stream().map(SlowSinkEvent::alert).filter(Objects::nonNull)
                .filter(a -> opened.alertId().equals(a.alertId())).allMatch(AlertState::active));
    }

    @Test public void delayedRelinkRebasesAndRejectsChangedWindowOrBinding() throws Exception {
        var scene = new Scene("delayed_relink");
        scene.config.maxCoastFrames = 1;
        scene.config.admissionMinObservations = 2;
        scene.config.admissionMinDurationUs = 40_000;
        scene.frame(40_000, List.of(BOAT), List.of());
        var old = scene.frame(40_000, List.of(BOAT), List.of()).track();
        for (int i = 0; i < 23; i++) scene.push(40_000, List.of(), List.of());
        var moved = box(100, 300, 0);
        var birth = scene.frame(40_000, List.of(moved), List.of()).track();
        var target = scene.frame(40_000, List.of(moved), List.of()).track();
        assertNotEquals(old.trackletIdentity().trackletId(), birth.trackletIdentity().trackletId());
        assertEquals(birth.trackletIdentity().trackletId(), target.trackletIdentity().trackletId());
        assertTrue(target.trackletIdentity().trackletVersion() > birth.trackletIdentity().trackletVersion());
        assertTrue(scene.anomalies.stream().anyMatch(a -> a.type() == AnomalyEvent.Type.OCCLUSION_RELINK
                && old.targetId().equals(a.candidateTrackId())));
        long start = target.eventTimeUs() - 40_000, end = target.eventTimeUs();
        String survivor = old.canonicalEntityId(), source = target.canonicalEntityId();
        var fragment = target.trackletIdentity();
        for (int i = 0; i < 15; i++) scene.push(40_000, List.of(moved), List.of());
        var command = authoritativeMerge(scene, target, old.targetId());
        var invariant = command.targetInvariant();
        var badWindow = new TargetInvariant(invariant.candidates(), start - 1, end,
                invariant.evidenceDigest(), invariant.readVersions(), invariant.writeVersions());
        var bad = scene.engine.submit(withInvariant(command, "outside-window", badWindow), scene);
        assertEquals("scope_mismatch", bad.reason());
        assertEquals("scope_time_window", bad.decisionAudit().field());
        var good = scene.engine.submit(command, scene);
        assertEquals(good.reason(), RevisionReceipt.APPLIED, good.status());
        assertEquals("REBASED_APPLIED", good.decisionAudit().outcome());
        assertTrue(good.decisionAudit().observedVersions().get("tracklet:" + fragment.trackletId()) > fragment.trackletVersion());
        assertEquals(List.of(survivor), good.canonicalEntityIds());
        assertTrue(scene.updates.stream().anyMatch(event -> event.identityChange() != null
                && event.revisionReceipt() == good && event.decisionAudit() != null));
        var stale = scene.engine.submit(withInvariant(command, "changed-binding", invariant), scene);
        assertEquals(RevisionReceipt.REJECTED, stale.status());
        assertEquals("entity_binding", stale.decisionAudit().field());
        assertEquals(survivor, scene.frame(40_000, List.of(moved), List.of()).track().canonicalEntityId());
        var audit = scene.updates.stream().map(SlowSinkEvent::decisionAudit).filter(Objects::nonNull).toList();
        var outcomes = audit.stream().map(DecisionAuditEvent::outcome).toList();
        assertTrue(outcomes.indexOf("LOST") >= 0 && outcomes.indexOf("LOST") < outcomes.indexOf("DORMANT"));
        assertTrue(outcomes.indexOf("DORMANT") < outcomes.indexOf("RELINKED"));
        String out = System.getProperty("observation.replay.out");
        if (out != null) new com.fasterxml.jackson.databind.ObjectMapper().writerWithDefaultPrettyPrinter()
                .writeValue(java.nio.file.Path.of(out, "layer2-delayed-relink-fixture.json").toFile(),
                        Map.of("gapFrames", 24, "delayedFrames", 15, "receipts", List.of(bad, good, stale),
                                "audit", audit, "anomalies", scene.anomalies));
    }

    @Test public void dynamicMemoryRecoversNoRadarReturnsAfterTwentyFourThroughEightyFrames() throws Exception {
        for (int gapFrames : new int[]{24, 48, 72, 80}) {
            var scene = new Scene("dynamic_gap_" + gapFrames);
            scene.config.maxCoastFrames = 1;
            scene.config.admissionMinObservations = 2;
            scene.config.admissionMinDurationUs = 40_000;
            var ship = box(400, 600, 0);
            scene.push(41_667, List.of(ship), List.of());
            scene.push(41_667, List.of(ship), List.of());
            var old = scene.latest().get(0).track();
            for (int frame = 0; frame < gapFrames; frame++) scene.push(41_667, List.of(), List.of());
            scene.push(41_667, List.of(ship), List.of());
            String newTrack = scene.latest().get(0).track().targetId();
            assertNotEquals(old.targetId(), newTrack);
            assertEquals(Set.of(old.targetId()), scene.engine.candidatesFor(newTrack).keySet());
            scene.push(41_667, List.of(ship), List.of());
            assertEquals(newTrack, scene.latest().get(0).track().targetId());
            assertEquals(old.canonicalEntityId(), scene.engine.entityRegistry().resolve(old.targetId()));
            assertTrue(scene.anomalies.stream().anyMatch(anomaly ->
                    anomaly.type() == AnomalyEvent.Type.OCCLUSION_RELINK
                            && newTrack.equals(anomaly.targetId())
                            && old.targetId().equals(anomaly.candidateTrackId())));
            var target = scene.latest().get(0).track();
            var command = authoritativeMerge(scene, target, old.targetId());
            assertEquals("gap frames: " + gapFrames, RevisionReceipt.APPLIED,
                    scene.engine.submit(command, scene).status());
            assertEquals(old.canonicalEntityId(), scene.engine.entityRegistry().resolve(newTrack));
        }
    }

    @Test public void confirmedRelinkCommandSurvivesRetirementOfItsWriteTarget() throws Exception {
        var scene = new Scene("retired_relink_target");
        scene.config.maxCoastFrames = 1;
        scene.config.admissionMinObservations = 2;
        scene.config.admissionMinDurationUs = 40_000;
        var ship = box(400, 600, 0);
        scene.push(41_667, List.of(ship), List.of());
        var old = scene.frame(41_667, List.of(ship), List.of()).track();
        for (int i = 0; i < 24; i++) scene.push(41_667, List.of(), List.of());
        scene.push(41_667, List.of(ship), List.of());
        var target = scene.frame(41_667, List.of(ship), List.of()).track();
        var command = authoritativeMerge(scene, target, old.targetId());
        for (int i = 0; i < 4; i++) scene.push(41_667, List.of(), List.of());
        assertEquals(EntityIdentity.TrackPhase.RETIRED, scene.engine.entityRegistry().tracklet(target.targetId()).phase());
        var receipt = scene.engine.submit(command, scene);
        assertEquals(receipt.reason(), RevisionReceipt.APPLIED, receipt.status());
        assertEquals(old.canonicalEntityId(), scene.engine.entityRegistry().resolve(target.targetId()));
    }

    @Test public void overlappingMeasuredBoxesAndAnUnanchoredCoastDoNotWriteCannotLink() throws Exception {
        var scene = new Scene("coast_cannot_link_guard");
        var first = box(400, 500, 0);
        var overlapping = box(435, 535, 0);
        for (int i = 0; i < 4; i++) scene.push(41_667, List.of(first, overlapping), List.of());
        assertEquals(2, scene.latest().size());
        assertTrue(scene.engine.entityRegistry().cannotLinks().isEmpty());
        scene.push(41_667, List.of(first), List.of());
        assertTrue(scene.engine.entityRegistry().cannotLinks().isEmpty());
    }

    @Test public void dormantReviewRetainsMeasuredCropsAfterTheFrameRingRotates() throws Exception {
        var scene = new Scene("measured_keyframes");
        scene.config.historyPerTarget = 3;
        scene.config.maxCoastFrames = 6;
        scene.config.admissionMinObservations = 2;
        scene.config.admissionMinDurationUs = 40_000;
        var ship = box(400, 600, 0);
        for (int i = 0; i < 20; i++) scene.push(41_667, List.of(ship), List.of());
        var old = scene.latest().get(0).track();
        for (int i = 0; i < 70; i++) scene.push(41_667, List.of(), List.of());
        scene.push(41_667, List.of(ship), List.of());
        var next = scene.latest().get(0).track();
        var cache = EvidenceRingBuffer.nodeCache();
        var ordinary = cache.read(scene.engine.evidenceKey(), old.targetId(), next.eventTimeUs());
        assertTrue(ordinary.stream().noneMatch(e -> e.track().missedFrames() == 0));
        var retained = scene.engine.relinkHistory(ordinary, next.targetId(), Set.of(old.targetId()), next.eventTimeUs());
        var measured = retained.stream().filter(e -> e.track().missedFrames() == 0).toList();
        var historical = measured.stream().filter(e -> e.track().targetId().equals(old.targetId())).toList();
        assertTrue(historical.size() >= 6 && historical.size() <= 14);
        assertTrue(historical.stream().allMatch(e -> e.track().eventTimeUs() <= old.eventTimeUs() && e.frameRef() != null));
        assertTrue(measured.stream().anyMatch(e -> e.track().targetId().equals(next.targetId())));
    }

    @Test public void sameFrameVesselsAreCannotLinkAndTentativeRetirementConsumesNoPublicLabel() throws Exception {
        var scene = new Scene("cannot_link_same_frame");
        scene.config.admissionMinObservations = 2;
        scene.config.admissionMinDurationUs = 40_000;
        var left = box(100, 200, 0);
        var right = box(700, 800, 0);
        scene.push(41_667, List.of(left, right), List.of());
        scene.push(41_667, List.of(left, right), List.of());
        var tracks = scene.latest().stream().map(FrameTracks.Observation::track).toList();
        assertEquals(2, tracks.size());
        assertTrue(tracks.stream().allMatch(track -> track.trackPhase() == EntityIdentity.TrackPhase.CONFIRMED));
        assertFalse(scene.engine.entityRegistry().canMerge(tracks.get(0).canonicalEntityId(),
                tracks.get(1).canonicalEntityId()));
        assertTrue(scene.engine.entityRegistry().cannotLinks().stream().anyMatch(pair ->
                pair.firstTrackletId().equals(tracks.get(0).targetId())
                        && pair.secondTrackletId().equals(tracks.get(1).targetId())));

        var falseScene = new Scene("tentative_numbering");
        falseScene.config.admissionMinObservations = 3;
        falseScene.config.admissionMinDurationUs = 40_000;
        var phantom = box(100, 200, 0);
        falseScene.push(41_667, List.of(phantom), List.of());
        var tentative = falseScene.latest().get(0).track();
        assertEquals(EntityIdentity.TrackPhase.TENTATIVE, tentative.trackPhase());
        assertNull(tentative.canonicalEntityId());
        assertNull(falseScene.latest().get(0).snapshot().identity().publicLabel());
        for (int i = 0; i < 12; i++) falseScene.push(41_667, List.of(), List.of());
        var confirmed = box(500, 600, 0);
        falseScene.push(41_667, List.of(confirmed), List.of());
        for (int i = 0; i < 3; i++) falseScene.push(200_000, List.of(confirmed), List.of());
        var vessel = falseScene.latest().get(0).track();
        assertEquals("船 #1", falseScene.engine.entityRegistry().publicLabel(vessel.targetId()));
        assertTrue(vessel.canonicalEntityId().endsWith("/entity/1"));
    }

    @Test public void twoHundredFortyFrameDepartureClosesWithoutCandidateRecall() throws Exception {
        var scene = new Scene("long_departure_closes");
        scene.config.maxCoastFrames = 1;
        scene.config.admissionMinObservations = 2;
        scene.config.admissionMinDurationUs = 40_000;
        var ship = box(400, 600, 0);
        scene.push(41_667, List.of(ship), List.of());
        scene.push(41_667, List.of(ship), List.of());
        var old = scene.latest().get(0).track();
        for (int frame = 0; frame < 240; frame++) scene.push(41_667, List.of(), List.of());
        scene.push(41_667, List.of(ship), List.of());
        String newTrack = scene.latest().get(0).track().targetId();
        assertNotEquals(old.canonicalEntityId(), scene.latest().get(0).track().canonicalEntityId());
        assertTrue(scene.engine.candidatesFor(newTrack).isEmpty());
        scene.push(41_667, List.of(ship), List.of());
        assertEquals(newTrack, scene.latest().get(0).track().targetId());
        assertFalse(scene.anomalies.stream().anyMatch(anomaly ->
                anomaly.type() == AnomalyEvent.Type.OCCLUSION_RELINK
                        && old.targetId().equals(anomaly.candidateTrackId())));
    }

    @Test public void repeatedFragmentMergesReuseOnlyTheTrailingNumberAfterRestore() throws Exception {
        var registry = new EntityRegistry("s", "r", 4);
        registry.register("main", 1);
        var main = registry.confirm("main", null);
        for (int i = 0; i < 3; i++) {
            var fragment = "return-" + i;
            registry.register(fragment, 2 + i);
            var provisionalRoot = registry.confirm(fragment, null, false);
            assertEquals(0L, registry.operatorNumber(fragment));
            registry.assignOperatorNumber(fragment);
            assertEquals(2L, registry.operatorNumber(fragment));
            registry.merge("merge-" + i, main, provisionalRoot, List.of(), "test");
            registry = roundTripRegistry(registry);
            assertEquals(1L, registry.operatorNumber(fragment));
        }
        registry.register("other-vessel", 10);
        assertTrue(registry.confirm("other-vessel", null).endsWith("/entity/5"));
        assertEquals(2L, registry.operatorNumber("other-vessel"));
        try {
            registry.rollback("rollback", "merge-2", List.of(), "test");
            fail("a reclaimed number already belongs to another vessel");
        } catch (IllegalArgumentException failure) {
            assertEquals("rollback_requires_review", failure.getMessage());
        }
    }

    @Test public void mergingLowerNumberPreservesIndependentHigherNumber() {
        var registry = new EntityRegistry("s", "r", 4);
        registry.register("main", 1);
        var main = registry.confirm("main", null);
        registry.register("fragment", 2);
        var fragment = registry.confirm("fragment", null);
        registry.register("true-third", 3);
        registry.confirm("true-third", null);
        registry.retire("true-third");
        registry.merge("merge", main, fragment, List.of(), "test");
        registry.register("new", 4);
        registry.confirm("new", null);
        assertEquals(1L, registry.operatorNumber("fragment"));
        assertEquals(3L, registry.operatorNumber("true-third"));
        assertEquals(4L, registry.operatorNumber("new"));
        registry.rollback("undo-merge", "merge", List.of(), "test");
        assertEquals(2L, registry.operatorNumber("fragment"));
    }

    private static EntityRegistry roundTripRegistry(EntityRegistry registry) throws Exception {
        var bytes = new ByteArrayOutputStream();
        try (var stream = new ObjectOutputStream(bytes)) {
            stream.writeObject(registry);
        }
        try (var stream = new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            return (EntityRegistry) stream.readObject();
        }
    }

    @Test public void weakTwoFrameFragmentDoesNotReplaceMeasuredPredecessor() throws Exception {
        var scene = new Scene("precedessor_through_two_observations");
        scene.config.maxCoastFrames = 1;
        scene.config.admissionMinObservations = 2;
        scene.config.admissionMinDurationUs = 40_000;
        var main = box(480, 630, 0);
        var next = box(700, 850, 0);
        var noise = box(684, 834, 0);
        for (int i = 0; i < 8; i++) scene.push(100_000, List.of(main), List.of());
        var original = scene.latest().get(0).track();
        for (int i = 0; i < 5; i++) scene.push(100_000, List.of(), List.of());
        for (int i = 0; i < 2; i++) scene.push(100_000, List.of(noise), List.of());
        var shortTrack = scene.latest().get(0).track();
        assertNotEquals(original.targetId(), shortTrack.targetId());
        assertEquals(Long.valueOf(0L), shortTrack.operatorNumber());
        for (int i = 0; i < 4; i++) scene.push(100_000, List.of(), List.of());
        for (int i = 0; i < 5; i++) scene.push(100_000, List.of(next), List.of());
        var current = scene.latest().get(0).track();
        assertNotEquals(shortTrack.targetId(), current.targetId());
        assertEquals(Long.valueOf(0L), current.operatorNumber());
        assertEquals(Set.of(original.targetId()), scene.engine.reviewCandidatesFor(current.targetId()).keySet());
        assertTrue(scene.engine.applyRevisionCommand(authoritativeMerge(scene, current, original.targetId()), scene));
        assertEquals(original.canonicalEntityId(), scene.engine.entityRegistry().resolve(current.targetId()));
        assertEquals(1L, scene.engine.entityRegistry().operatorNumber(current.targetId()));
    }

    @Test public void cameraMotionCompensatesPredictionAndEdgeSamplesReceiveLowerWeight() throws Exception {
        var scene = new Scene("camera_motion_compensation");
        scene.config.admissionMinObservations = 3;
        scene.config.admissionMinDurationUs = 40_000;
        var estimate = new cn.ship716.nav.contract.CameraMotionEstimate(30, 0, .9, .9, .5, 1920, 1080, 0);
        scene.pushWithMotion(41_667, List.of(box(400, 600, 0)), estimate);
        scene.pushWithMotion(41_667, List.of(box(430, 630, 0)),
                new cn.ship716.nav.contract.CameraMotionEstimate(30, 0, .9, .9, .5, 1920, 1080, 1));
        scene.pushWithMotion(41_667, List.of(box(460, 660, 0)),
                new cn.ship716.nav.contract.CameraMotionEstimate(30, 0, .9, .9, .5, 1920, 1080, 2));
        var track = scene.latest().get(0).track();
        assertTrue(Math.abs(track.velocityX()) < 80);
        var center = box(400, 600, 0);
        var clipped = new DetectionBox(0, 200, 80, 300, .9, 0, "ship");
        assertTrue(ImageMotion.measurementWeight(clipped, 1920, 1080)
                < ImageMotion.measurementWeight(center, 1920, 1080));
    }

    private static RevisionCommand authoritativeMerge(Scene scene, TrackState target, String candidateId) {
        var anomaly = scene.anomalies.stream().filter(event -> event.type() == AnomalyEvent.Type.OCCLUSION_RELINK
                        && target.targetId().equals(event.targetId())
                        && candidateId.equals(event.candidateTrackId()))
                .findFirst().orElseThrow();
        long asOf = scene.engine.latestFrameTimeUs();
        var history = new ArrayList<EvidenceRingBuffer.Evidence>();
        history.addAll(EvidenceRingBuffer.nodeCache().read(scene.engine.evidenceKey(), target.targetId(), asOf));
        history.addAll(EvidenceRingBuffer.nodeCache().read(scene.engine.evidenceKey(), candidateId, asOf));
        var candidateVersions = scene.engine.reviewCandidatesFor(target.targetId());
        var expectedEntities = new TreeMap<String, Long>();
        for (var evidence : history) {
            var track = evidence.track();
            if (track.canonicalEntityId() != null)
                expectedEntities.put(track.canonicalEntityId(), track.entityVersion());
        }
        var input = new ReviewInput("relink-review", "relink-attempt", anomaly,
                anomaly.eventTimeUs() + scene.config.reviewWaitUs, candidateVersions, history,
                List.of(), expectedEntities, target);
        var bundle = scene.engine.reviewEvidence(input, asOf);
        var hypothesis = bundle.hypothesis();
        String survivor = history.stream().map(EvidenceRingBuffer.Evidence::track)
                .filter(track -> candidateId.equals(track.targetId())).map(TrackState::canonicalEntityId)
                .filter(Objects::nonNull).findFirst().orElseThrow();
        String source = target.canonicalEntityId();
        var versions = Map.of(survivor, expectedEntities.get(survivor), source, expectedEntities.get(source));
        var prior = history.stream().map(EvidenceRingBuffer.Evidence::track)
                .filter(track -> candidateId.equals(track.targetId()))
                .max(Comparator.comparingLong(TrackState::eventTimeUs)).orElseThrow();
        var bindings = List.of(
                new TargetInvariant.Binding(target.targetId(), target.trackletIdentity().trackletId(),
                        target.trackletIdentity().trackletVersion(), source, target.trackPhase()),
                new TargetInvariant.Binding(prior.targetId(), prior.trackletIdentity().trackletId(),
                        prior.trackletIdentity().trackletVersion(), survivor, prior.trackPhase()));
        var refs = List.of("review:" + anomaly.eventTimeUs(), "track:" + candidateId + "@" + prior.eventTimeUs());
        var reads = new TreeMap<String, Long>();
        versions.forEach((entity, version) -> reads.put("entity:" + entity, version));
        reads.put("tracklet:" + target.trackletIdentity().trackletId(), target.trackletIdentity().trackletVersion());
        reads.put("tracklet:" + prior.trackletIdentity().trackletId(), prior.trackletIdentity().trackletVersion());
        var writes = new TreeMap<String, Long>();
        versions.forEach((entity, version) -> writes.put("entity:" + entity, version));
        var invariant = new TargetInvariant(bindings, anomaly.windowStartUs(), anomaly.eventTimeUs(),
                TargetInvariant.digest(refs), reads, writes);
        var payload = new com.fasterxml.jackson.databind.ObjectMapper().createObjectNode()
                .put("survivorEntityId", survivor).put("sourceEntityId", source)
                .put("hypothesisId", hypothesis.id()).put("generation", hypothesis.generation())
                .put("candidateGraphEpoch", hypothesis.candidateGraphEpoch())
                .put("validUntil", hypothesis.validUntilUs()).put("relinkPhysicsFeasible", true)
                .put("relinkPhysicsScore", .9).put("relinkPhysicsGapUs", anomaly.eventTimeUs() - prior.eventTimeUs())
                .put("relinkVisualScore", .95).put("relinkVisualMargin", .2);
        String operation = RevisionCommand.MERGE_ENTITY;
        var scope = new RevisionCommand.RevisionScope(operation, List.of(survivor, source), List.of(),
                anomaly.windowStartUs(), anomaly.eventTimeUs());
        return new RevisionCommand("scenario", "test", target.targetId(), target.revision(), anomaly.eventTimeUs(),
                operation, refs.get(0), scene.clip, "authoritative-merge-" + target.targetId(), survivor, null,
                candidateId, anomaly, "authoritative-revision-" + target.targetId(), scope, anomaly.eventTimeUs(),
                hypothesis.validUntilUs(), .95, versions, payload, refs, scene.config.policyVersion, null, invariant);
    }

    private static RevisionCommand withInvariant(RevisionCommand command, String revisionId,
                                                 TargetInvariant invariant) {
        return new RevisionCommand(command.scenarioId(), command.runId(), command.targetId(),
                command.expectedVersion(), command.eventTimeUs(), command.operation(), command.evidenceRef(),
                command.clipId(), command.commandId() + "/" + revisionId, command.canonicalTrackId(),
                command.expectedCanonicalVersion(), command.candidateTrackId(), command.sourceAnomaly(),
                revisionId, command.scope(), command.issuedAtUs(), command.expiresAtUs(), command.confidence(),
                command.expectedEntityVersions(), command.payload(), command.evidenceRefs(), command.policyVersion(),
                command.rollbackOf(), invariant);
    }

    @Test public void dormantGateExpandsAndExpiresInEventTime() {
        var pool = new DormantEntityPool(1, 3_000_000);
        var entry = new DormantEntityPool.Entry("entity", "fragment", 1_000_000, 1_000_000, 40, 50,
                0, 0, 4, 4, 80, 100, .9, null, 1, null);
        assertNull(pool.put(entry));
        var displaced = box(140, 220, 0);
        assertTrue(pool.candidates(displaced, 1_000_000).isEmpty());
        assertEquals(List.of(entry), pool.candidates(displaced, 2_000_000));
        assertTrue(pool.candidates(displaced, 4_000_000).isEmpty());
        assertEquals(List.of(entry), pool.expire(4_000_000));
        assertTrue(pool.expire(4_000_001).isEmpty());
        assertTrue(pool.candidates(displaced, 4_000_001).isEmpty());
    }

    @Test public void crossingWithCompetingRelinkCandidatesKeepsBothEntitiesIndependent() throws Exception {
        var scene = new Scene("competing_crossing");
        scene.config.maxCoastFrames = 1;
        scene.config.admissionMinObservations = 2;
        scene.config.admissionMinDurationUs = 200_000;
        var approaching = List.of(box(0, 80, 0), box(200, 280, 0));
        scene.push(200_000, approaching, List.of());
        scene.push(200_000, List.of(box(30, 110, 0), box(170, 250, 0)), List.of());
        var originals = scene.latest().stream().map(FrameTracks.Observation::track).toList();
        assertEquals(2, originals.size());
        scene.push(200_000, List.of(box(60, 140, 0), box(140, 220, 0)), List.of());
        assertEquals(originals.stream().map(TrackState::canonicalEntityId).toList(),
                scene.latest().stream().map(row -> row.track().canonicalEntityId()).toList());
        scene.push(200_000, List.of(), List.of());
        scene.push(200_000, List.of(), List.of());
        assertTrue(scene.latest().isEmpty());

        // The targets emerge on opposite sides after their paths cross during the occlusion.
        scene.push(200_000, List.of(box(150, 230, 0), box(50, 130, 0)), List.of());
        assertEquals(2, scene.latest().size());
        var oldIds = Set.of(originals.get(0).targetId(), originals.get(1).targetId());
        var newIds = new HashSet<String>();
        for (var row : scene.latest()) {
            String target = row.track().targetId();
            assertTrue(newIds.add(target));
            assertFalse(oldIds.contains(target));
            assertEquals(oldIds, scene.engine.candidatesFor(target).keySet());
        }
        scene.push(200_000, List.of(box(150, 230, 0), box(50, 130, 0)), List.of());
        scene.push(200_000, List.of(box(150, 230, 0), box(50, 130, 0)), List.of());
        var relinks = scene.anomalies.stream().filter(a -> a.type() == AnomalyEvent.Type.OCCLUSION_RELINK).toList();
        assertEquals(2, relinks.size());
        assertTrue(relinks.stream().allMatch(a -> a.candidateTrackId() == null));
        assertEquals(2, scene.updates.stream().map(SlowSinkEvent::decisionAudit).filter(Objects::nonNull)
                .filter(a -> "DIAGNOSTIC_ONLY".equals(a.outcome())
                        && "candidate_graph_requires_slow_review".equals(a.reasonCode())).count());

        scene.push(200_000, List.of(box(180, 260, 0), box(20, 100, 0)), List.of());
        var separated = scene.latest().stream().map(FrameTracks.Observation::track).toList();
        assertEquals(newIds, new HashSet<>(separated.stream().map(TrackState::targetId).toList()));
        assertEquals(2, separated.size());
        var ids = Set.of(separated.get(0).canonicalEntityId(), separated.get(1).canonicalEntityId());
        assertEquals(2, ids.size());
        assertTrue(originals.stream().noneMatch(track -> ids.contains(track.canonicalEntityId())));
        assertFalse(scene.updates.stream().anyMatch(update -> update.identityChange() != null));
        assertTrue(scene.urgent.isEmpty());
    }

    @SuppressWarnings("unchecked") static <T> T copy(T value) throws Exception {
        var bytes = new ByteArrayOutputStream();
        try (var out = new ObjectOutputStream(bytes)) { out.writeObject(value); }
        try (var in = new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) { return (T) in.readObject(); }
    }

    private static DetectionBox box(double x1, double x2, int classId) {
        return new DetectionBox(x1, 0, x2, 100, 0.99, classId, "ship");
    }
    private record Return(double range, double u, double speed) {}
    private static List<Return> returns(double range, double u, double speed, int count) {
        var points = new ArrayList<Return>();
        for (int i = 0; i < count; i++) points.add(new Return(range + (i - (count - 1) / 2.0) * 0.1, u, speed));
        return points;
    }
    private static List<Return> both(List<Return> a, List<Return> b) {
        var points = new ArrayList<>(a); points.addAll(b); return points;
    }

    private static final class Scene implements FusionEngine.Outputs {
        final FusionConfig config = new FusionConfig();
        final String clip;
        FusionEngine engine;
        long time;
        final List<FrameTracks> frames = new ArrayList<>();
        final List<FastSinkEvent> urgent = new ArrayList<>();
        final List<SlowSinkEvent> updates = new ArrayList<>();
        final List<AnomalyEvent> anomalies = new ArrayList<>();
        int frameIndex;

        Scene(String clip) {
            this.clip = clip;
            config.outOfOrderUs = config.pairingWindowUs = 0;
            engine = new FusionEngine(config, "scenario", "test", clip, 0);
            EvidenceRingBuffer.nodeCache().clear(engine.evidenceKey());
        }
        void push(long step, List<DetectionBox> boxes, List<Return> returns) throws Exception {
            pushWithMotion(step, boxes, returns, null);
        }
        void pushWithMotion(long step, List<DetectionBox> boxes,
                            cn.ship716.nav.contract.CameraMotionEstimate motion) throws Exception {
            pushWithMotion(step, boxes, List.of(), motion);
        }
        void pushWithMotion(long step, List<DetectionBox> boxes, List<Return> returns,
                            cn.ship716.nav.contract.CameraMotionEstimate motion) throws Exception {
            time += step;
            int index = ++frameIndex;
            var points = returns.stream().map(p -> new RadarPoint(time, p.range(), p.speed(), p.speed(),
                    0, 0, 20, 0, 0, 0, p.u(), 50, true)).toList();
            var radar = new RadarSweepEvent("scenario", "test", clip, time, time, points);
            engine.accept(new NavInputEvent(null, radar, null, false), null, this);
            var frame = new ImageFrameEvent("scenario", "test", clip, time, time, "test.jpg", index);
            var detection = new DetectionResult("scenario", "test", time, time, boxes, 0, "ok", "fixture");
            engine.accept(new NavInputEvent(frame, null, null, false),
                    motion == null ? detection : detection.withCameraMotion(motion), this);
        }
        FrameTracks.Observation frame(long step, List<DetectionBox> boxes, List<Return> returns) throws Exception {
            push(step, boxes, returns);
            assertEquals(time, frames.get(frames.size() - 1).eventTimeUs());
            assertEquals(1, latest().size());
            return latest().get(0);
        }
        List<FrameTracks.Observation> latest() { return frames.get(frames.size() - 1).tracks(); }
        long clears() { return updates.stream().filter(row -> row.alert() != null && "radar_clear".equals(row.alert().reason())).count(); }
        public void tracks(FrameTracks frame) { frames.add(frame); }
        public void urgent(FastSinkEvent alert) { urgent.add(alert); }
        public void anomaly(AnomalyEvent anomaly) { anomalies.add(anomaly); }
        public void relinkReview(AnomalyEvent anomaly) { anomalies.add(anomaly); }
        public void update(SlowSinkEvent update) { updates.add(update); }
    }
}
