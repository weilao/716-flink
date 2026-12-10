package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.AlertState;
import cn.ship716.nav.contract.AnomalyEvent;
import cn.ship716.nav.contract.RevisionCommand;
import cn.ship716.nav.contract.RevisionReceipt;
import cn.ship716.nav.contract.TrackState;
import org.junit.Test;

import java.util.List;
import java.util.Set;

import static cn.ship716.nav.contract.EntityIdentity.TrackPhase.CONFIRMED;
import static cn.ship716.nav.contract.EntityIdentity.TrackPhase.RETIRED;
import static cn.ship716.nav.contract.ModalityState.BIMODAL_CONFIRMED;
import static cn.ship716.nav.fusion.EntityContinuityBlindTest.Scene;
import static cn.ship716.nav.fusion.EntityContinuityBlindTest.Ship;
import static cn.ship716.nav.fusion.EntityContinuityBlindTest.ship;
import static org.junit.Assert.*;

public class EntityCrossingBlindTest {
    private static final long STEP_US = 200_000;

    @Test
    public void parallelAndCrossingTracksRetainSeparateEntitiesWithoutFastLaneForcedMerge() throws Exception {
        Scene scene = new Scene("crossing-competition", config -> config.maxCoastFrames = 1);
        for (int shift : new int[]{0, 5, 10, 15}) {
            scene.push(STEP_US, ship(100 + shift, 32), ship(265 + shift, 48));
        }
        TrackState first = scene.at(115);
        TrackState second = scene.at(280);
        Set<String> before = Set.of(first.canonicalEntityId(), second.canonicalEntityId());
        assertEquals(before, scene.activeEntities());

        for (int[] positions : new int[][]{{137, 258}, {159, 236}, {181, 214}, {203, 192}, {225, 170}}) {
            scene.push(STEP_US, ship(positions[0], 32), ship(positions[1], 48));
            assertEquals(before, scene.activeEntities());
            assertEquals(scene.tracks().toString(), first.targetId(), scene.at(positions[0]).targetId());
            assertEquals(scene.tracks().toString(), second.targetId(), scene.at(positions[1]).targetId());
        }
        scene.push(STEP_US);
        assertEquals(before, scene.activeEntities());
        scene.push(STEP_US);
        assertTrue(scene.tracks().isEmpty());
        assertEquals(RETIRED, scene.registry().tracklet(first.targetId()).phase());
        assertEquals(RETIRED, scene.registry().tracklet(second.targetId()).phase());

        scene.push(STEP_US, ship(246, 32), ship(150, 48));
        String firstReturn = scene.at(246).targetId();
        String secondReturn = scene.at(150).targetId();
        Set<String> oldTracks = Set.of(first.targetId(), second.targetId());
        assertEquals(oldTracks, scene.engine.candidatesFor(firstReturn).keySet());
        assertTrue(scene.engine.candidatesFor(secondReturn).containsKey(second.targetId()));
        for (int i = 0; i < 3; i++)
            scene.push(STEP_US, ship(246, 32), ship(150, 48));
        AnomalyEvent competition = scene.anomalies.stream()
                .filter(event -> event.type() == AnomalyEvent.Type.OCCLUSION_RELINK)
                .filter(event -> firstReturn.equals(event.targetId())).findFirst().orElseThrow();
        assertNull(competition.candidateTrackId());
        assertTrue(competition.detail().contains(first.targetId()));
        assertTrue(competition.detail().contains(second.targetId()));

        scene.push(STEP_US, ship(263, 32), ship(133, 48));
        TrackState firstConfirmed = scene.at(263);
        TrackState secondConfirmed = scene.at(133);
        Set<String> after = Set.of(firstConfirmed.canonicalEntityId(), secondConfirmed.canonicalEntityId());
        assertTrue(before.stream().noneMatch(after::contains));
        assertEquals(after, scene.activeEntities());
        for (int shift : new int[]{15, 25, 35}) {
            scene.push(STEP_US, ship(263 + shift, 32), ship(133 - shift, 48));
            assertEquals(after, scene.activeEntities());
            assertEquals(firstReturn, scene.at(263 + shift).targetId());
            assertEquals(secondReturn, scene.at(133 - shift).targetId());
            assertEquals(firstConfirmed.canonicalEntityId(), scene.at(263 + shift).canonicalEntityId());
            assertEquals(secondConfirmed.canonicalEntityId(), scene.at(133 - shift).canonicalEntityId());
        }
        assertEquals(first.canonicalEntityId(), scene.registry().resolve(first.targetId()));
        assertEquals(second.canonicalEntityId(), scene.registry().resolve(second.targetId()));
        assertTrue(scene.registry().history().isEmpty());
        assertFalse(scene.updates.stream().anyMatch(event -> event.identityChange() != null));
    }

    @Test
    public void kinematicVelocityCounterEvidenceRejectsIncompatibleRelinkCandidate() throws Exception {
        Scene scene = new Scene("crossing-kinematic-rejection", config -> config.maxCoastFrames = 0);
        for (int i = 0; i < 5; i++) scene.push(STEP_US, new Ship(120, 84 - 2.8 * i, -14));
        TrackState approaching = scene.at(120);
        assertEquals(BIMODAL_CONFIRMED, approaching.modalityState());
        assertTrue(approaching.radialVelocityMps() < -12);
        scene.push(STEP_US);
        assertEquals(RETIRED, scene.registry().tracklet(approaching.targetId()).phase());

        scene.push(STEP_US, new Ship(125, 67.2, -14), new Ship(650, 85, 14));
        TrackState plausible = scene.at(125);
        TrackState incompatible = scene.at(650);
        assertTrue(scene.time - approaching.eventTimeUs() < scene.config.maxOcclusionGapUs);
        assertTrue(incompatible.radialVelocityMps() > 12);
        assertTrue(incompatible.centerX() - approaching.centerX() > scene.config.relinkMaxProjectionResidualPx);
        Long candidateVersion = scene.engine.candidatesFor(plausible.targetId()).get(approaching.targetId());
        assertNotNull(candidateVersion);
        assertTrue(scene.engine.candidatesFor(incompatible.targetId()).isEmpty());
        assertFalse(scene.anomalies.stream().anyMatch(event -> event.type() == AnomalyEvent.Type.OCCLUSION_RELINK
                && incompatible.targetId().equals(event.targetId())));

        RevisionReceipt outsideGate = relink(scene, incompatible, approaching, candidateVersion, "outside-gate");
        assertEquals(RevisionReceipt.REJECTED, outsideGate.status());
        assertEquals("scope_or_operation_safety_gate", outsideGate.reason());
        RevisionReceipt stale = relink(scene, plausible, approaching, candidateVersion + 1, "stale-candidate");
        assertEquals(RevisionReceipt.REJECTED, stale.status());
        assertEquals("scope_or_operation_safety_gate", stale.reason());

        scene.push(STEP_US, new Ship(125, 64.4, -14), new Ship(650, 87.8, 14));
        TrackState returned = scene.at(125);
        TrackState receding = scene.at(650);
        assertEquals(plausible.targetId(), returned.targetId());
        assertEquals(incompatible.targetId(), receding.targetId());
        assertEquals(CONFIRMED, receding.trackPhase());
        assertTrue(receding.radialVelocityMps() > 12);
        Set<String> active = Set.of(returned.canonicalEntityId(), receding.canonicalEntityId());
        assertEquals(active, scene.activeEntities());
        assertFalse(active.contains(approaching.canonicalEntityId()));
        assertEquals(incompatible.targetId(), receding.canonicalTrackId());
        assertTrue(scene.registry().history().isEmpty());
    }

    @Test
    public void coexistingVesselsCannotMergeAndKeepTheCloseRangeAlertIndependent() throws Exception {
        Scene scene = new Scene("crossing-split-alert", config -> { });
        for (int i = 0; i < 4; i++) scene.push(STEP_US, ship(120, 15), ship(280, 45));
        TrackState close = scene.at(120);
        TrackState far = scene.at(280);
        String root = close.canonicalEntityId();
        assertEquals(1, scene.urgent.size());
        AlertState red = scene.urgent.get(0).alert();
        assertTrue(red.active());
        assertEquals(close.targetId(), red.targetId());
        assertTrue(red.rangeM() < scene.config.redAlertRangeM);
        assertTrue(far.rangeM() > scene.config.clearAlertRangeM);
        assertNotEquals(root, far.canonicalEntityId());
        assertFalse(scene.registry().canMerge(root, far.canonicalEntityId()));
        var rejected = scene.merge(close, far, .96);
        assertEquals(RevisionReceipt.REJECTED, rejected.status());
        assertEquals("cannot_link", rejected.reason());
        for (int i = 0; i < 3; i++) {
            scene.push(STEP_US, ship(120, 15), ship(280, 45));
            assertEquals(Set.of(root, far.canonicalEntityId()), scene.activeEntities());
            assertEquals(close.targetId(), scene.at(120).targetId());
            assertEquals(far.targetId(), scene.at(280).targetId());
            assertTrue(scene.at(280).rangeM() > scene.config.clearAlertRangeM);
        }
        assertEquals(Set.of(close.targetId()), scene.registry().entity(root).members().keySet());
        assertEquals(Set.of(far.targetId()), scene.registry().entity(far.canonicalEntityId()).members().keySet());
        assertEquals(1, scene.urgent.size());
    }

    private static RevisionReceipt relink(Scene scene, TrackState current, TrackState old, long candidateVersion,
                                          String commandId) throws Exception {
        return scene.engine.submit(new RevisionCommand(current.scenarioId(), current.runId(), current.targetId(),
                current.revision(), scene.time, "RELINK_TRACK", null, scene.clip, commandId,
                old.canonicalTrackId(), candidateVersion, old.targetId(), null), scene);
    }

    private static RevisionReceipt noteMissing(Scene scene, TrackState track) throws Exception {
        AnomalyEvent source = scene.anomalies.stream()
                .filter(event -> event.type() == AnomalyEvent.Type.MISSING_EVIDENCE)
                .filter(event -> track.targetId().equals(event.targetId())).reduce((earlier, later) -> later).orElseThrow();
        return scene.engine.submit(new RevisionCommand(track.scenarioId(), track.runId(), track.targetId(),
                track.revision(), scene.time, "ALERT_NOTE_MISSING", null, scene.clip, track.targetId() + "/note",
                null, null, null, source), scene);
    }
}
