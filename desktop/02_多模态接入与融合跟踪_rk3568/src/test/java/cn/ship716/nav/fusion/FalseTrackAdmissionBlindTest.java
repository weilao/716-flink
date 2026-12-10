package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.DetectionBox;
import cn.ship716.nav.contract.RevisionCommand;
import cn.ship716.nav.contract.RevisionReceipt;
import cn.ship716.nav.contract.SlowSinkEvent;
import cn.ship716.nav.contract.TrackState;
import cn.ship716.nav.fusion.ModalityDegradationBlindTest.Scene;
import org.junit.Test;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import static cn.ship716.nav.contract.EntityIdentity.TrackPhase.CONFIRMED;
import static cn.ship716.nav.contract.EntityIdentity.TrackPhase.SUPPRESSED;
import static cn.ship716.nav.contract.EntityIdentity.TrackPhase.TENTATIVE;
import static cn.ship716.nav.contract.ModalityState.BIMODAL_CONFIRMED;
import static cn.ship716.nav.contract.RevisionCommand.REJECT_FALSE_TRACK;
import static org.junit.Assert.*;

public class FalseTrackAdmissionBlindTest {
    @Test
    public void singleFrameFalseDetectionStaysTentativeAndNeverEmitsUrgentAlert() throws Exception {
        Scene scene = new Scene();
        scene.push(List.of(Scene.BOX), 12.0);
        TrackState candidate = scene.onlyTrack();
        assertTentative(candidate);
        assertEquals("valid", scene.onlyObservation().radarStatus());
        assertTrue(candidate.rangeM() < scene.config.redAlertRangeM);
        assertNoActiveAlert(scene);

        scene.push(scene.config.maxOcclusionGapUs + 200_000, null, null);
        assertTrue(scene.latest.tracks().isEmpty());
        assertNull(scene.engine.entityRegistry().resolve(candidate.targetId()));
        assertNoActiveAlert(scene);
    }

    @Test
    public void duplicateDetectionsWithinSameFrameDoNotDoubleCountAdmissionOrTriggerEarlyConfirm() throws Exception {
        Scene scene = new Scene();
        var shifted = new DetectionBox(1, 0, 201, 100, .98, 0, "ship");
        var duplicate = new DetectionBox(0, 0, 200, 100, .97, 0, "ship");
        scene.push(List.of(shifted, duplicate, Scene.BOX), null);
        TrackState first = scene.onlyTrack();
        assertTentative(first);
        assertEquals(Scene.BOX, scene.onlyObservation().bbox());
        assertNoActiveAlert(scene);

        for (int i = 0; i < 2; i++) {
            scene.push(List.of(Scene.BOX), null);
            TrackState pending = scene.onlyTrack();
            assertEquals(first.targetId(), pending.targetId());
            assertTentative(pending);
            assertNoActiveAlert(scene);
        }
        scene.push(List.of(Scene.BOX), null);
        TrackState admitted = scene.onlyTrack();
        assertEquals(first.targetId(), admitted.targetId());
        assertEquals(CONFIRMED, admitted.trackPhase());
        assertNotNull(admitted.canonicalEntityId());
        assertNoActiveAlert(scene);
    }

    @Test
    public void persistentFalseTrackRejectionSuppressesAndReAdmitsNewRealTargetAuditably() throws Exception {
        Scene scene = new Scene();
        TrackState phantom = scene.stable(13.0);
        assertEquals(1, scene.urgent.size());
        assertEquals(phantom.targetId(), scene.urgent.get(0).targetId());
        assertTrue(scene.urgent.get(0).alert().active());
        int postRejectionUpdates = scene.updates.size();

        var reject = revision(scene, phantom, phantom.revision(), phantom.entityVersion(), null);
        var rejected = scene.engine.submit(reject, scene);
        assertEquals(RevisionReceipt.APPLIED, rejected.status());
        verifyAudit(scene, reject, rejected, phantom.entityVersion());
        assertEquals(SUPPRESSED, revisionOutput(scene, rejected).track().trackPhase());
        assertEquals(SUPPRESSED, scene.engine.entityRegistry().tracklet(phantom.targetId()).phase());
        var clear = scene.updates.subList(postRejectionUpdates, scene.updates.size()).stream()
                .map(SlowSinkEvent::alert).filter(a -> a != null && "rejected_false_track".equals(a.reason()))
                .findFirst().orElseThrow();
        assertFalse(clear.active());
        assertEquals(phantom.canonicalEntityId(), clear.canonicalEntityId());

        scene.push(List.of(Scene.BOX), null);
        TrackState reappearance = scene.onlyTrack();
        assertNotEquals(phantom.targetId(), reappearance.targetId());
        assertTentative(reappearance);
        scene.push(scene.config.maxOcclusionGapUs + 200_000, null, null);
        assertTrue(scene.latest.tracks().isEmpty());

        scene.push(List.of(Scene.BOX), 36.0);
        TrackState initialReal = scene.onlyTrack();
        assertNotEquals(phantom.targetId(), initialReal.targetId());
        assertNotEquals(reappearance.targetId(), initialReal.targetId());
        assertTentative(initialReal);
        for (int i = 0; i < 3; i++) scene.push(List.of(Scene.BOX), 36.0);
        TrackState real = scene.onlyTrack();
        assertEquals(initialReal.targetId(), real.targetId());
        assertEquals(CONFIRMED, real.trackPhase());
        assertEquals(BIMODAL_CONFIRMED, real.modalityState());
        assertNotNull(real.canonicalEntityId());
        assertNotEquals(phantom.canonicalEntityId(), real.canonicalEntityId());
        assertEquals(1, scene.urgent.size());
        assertTrue(scene.updates.subList(postRejectionUpdates, scene.updates.size()).stream()
                .noneMatch(e -> e.alert() != null && e.alert().active()));

        long suppressedVersion = rejected.afterVersions().get(phantom.canonicalEntityId());
        var rollback = revision(scene, phantom, rejected.version(), suppressedVersion, rejected.revisionId());
        var restored = scene.engine.submit(rollback, scene);
        assertEquals(RevisionReceipt.ROLLED_BACK, restored.status());
        assertEquals(rejected.revisionId(), restored.rollbackOf());
        verifyAudit(scene, rollback, restored, suppressedVersion);
        TrackState restoredTrack = revisionOutput(scene, restored).track();
        assertEquals(phantom.targetId(), restoredTrack.targetId());
        assertEquals(phantom.canonicalEntityId(), restoredTrack.canonicalEntityId());
        assertEquals(CONFIRMED, restoredTrack.trackPhase());
        assertEquals(real.canonicalEntityId(), scene.engine.entityRegistry().resolve(real.targetId()));
        assertEquals(rejected, scene.engine.revisionLedger().receipt(rejected.revisionId()));
    }

    private static void assertTentative(TrackState track) {
        assertEquals(TENTATIVE, track.trackPhase());
        assertNull(track.canonicalEntityId());
    }

    private static void assertNoActiveAlert(Scene scene) {
        assertTrue(scene.urgent.isEmpty());
        assertTrue(scene.updates.stream().noneMatch(e -> e.alert() != null && e.alert().active()));
    }

    private static RevisionCommand revision(Scene scene, TrackState track, long trackVersion, long entityVersion,
                                            String rollbackOf) {
        String target = track.targetId();
        String entity = track.canonicalEntityId();
        var scope = new RevisionCommand.RevisionScope(REJECT_FALSE_TRACK, List.of(entity), List.of(target), null, null);
        return new RevisionCommand(Scene.SCENARIO, Scene.RUN, target, trackVersion, scene.time,
                REJECT_FALSE_TRACK, null, scene.clip, UUID.randomUUID().toString(), target, null, null, null,
                UUID.randomUUID().toString(), scope, null, null, .95, Map.of(entity, entityVersion), null,
                List.of(), "blind-test", rollbackOf);
    }

    private static void verifyAudit(Scene scene, RevisionCommand command, RevisionReceipt receipt, long beforeVersion) {
        String entity = command.scope().canonicalEntityIds().get(0);
        assertTrue(receipt.finalized());
        assertEquals(command.revisionId(), receipt.revisionId());
        assertEquals(Long.valueOf(beforeVersion), receipt.beforeVersions().get(entity));
        assertEquals(Long.valueOf(beforeVersion + 1), receipt.afterVersions().get(entity));
        assertEquals(receipt, scene.engine.revisionLedger().receipt(command.revisionId()));
    }

    private static SlowSinkEvent revisionOutput(Scene scene, RevisionReceipt receipt) {
        return scene.updates.stream().filter(e -> receipt.equals(e.revisionReceipt()) && e.track() != null)
                .findFirst().orElseThrow();
    }
}
