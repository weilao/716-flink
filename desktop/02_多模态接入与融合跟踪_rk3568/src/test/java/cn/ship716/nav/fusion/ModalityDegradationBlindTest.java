package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.AnomalyEvent;
import cn.ship716.nav.contract.DetectionBox;
import cn.ship716.nav.contract.DetectionResult;
import cn.ship716.nav.contract.FastSinkEvent;
import cn.ship716.nav.contract.FusionConfig;
import cn.ship716.nav.contract.ImageFrameEvent;
import cn.ship716.nav.contract.ModalityState;
import cn.ship716.nav.contract.RadarPoint;
import cn.ship716.nav.contract.RadarSweepEvent;
import cn.ship716.nav.contract.RevisionCommand;
import cn.ship716.nav.contract.RevisionReceipt;
import cn.ship716.nav.contract.SlowSinkEvent;
import cn.ship716.nav.contract.TrackState;
import cn.ship716.nav.replay.NavInputEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static cn.ship716.nav.contract.EntityIdentity.TrackPhase.CONFIRMED;
import static cn.ship716.nav.contract.ModalityState.*;
import static org.junit.Assert.*;

public class ModalityDegradationBlindTest {
    @Test
    public void radarSustainedWithoutVisionAndVisionHoldExpandsUncertaintyUntilBlindDegraded() throws Exception {
        Scene radar = new Scene();
        TrackState prior = radar.stable(15.0);
        assertRadarTrustExpires(radar, prior);
        long lastVisionUs = radar.onlyTrack().lastVisionUs();
        int previousUrgent = radar.urgent.size();
        assertEquals(1, previousUrgent);
        assertTrue(radar.urgent.get(0).alert().active());
        for (int i = 0; i < 4; i++) radar.push(null, 16.0);
        FrameTracks.Observation sustained = radar.onlyObservation();
        assertEquals(prior.targetId(), sustained.track().targetId());
        assertEquals(prior.canonicalEntityId(), sustained.track().canonicalEntityId());
        assertEquals(RADAR_SUSTAINED, sustained.track().modalityState());
        assertNull(sustained.bbox());
        assertEquals(Long.valueOf(lastVisionUs), sustained.track().lastVisionUs());
        assertEquals(Long.valueOf(radar.time), sustained.track().lastRadarUs());
        assertEquals("valid", sustained.radarStatus());
        assertEquals(16.0, sustained.track().rangeM(), 0.5);
        assertEquals(previousUrgent, radar.urgent.size());
        assertTrue(radar.updates.stream().noneMatch(e -> e.alert() != null && !e.alert().active()));

        Scene vision = new Scene();
        TrackState measured = vision.stable(37.0);
        double previousUncertainty = measured.rangeUncertaintyM();
        vision.push(400_000, List.of(Scene.BOX), null);
        vision.push(400_000, List.of(Scene.BOX), null);
        for (long age : List.of(1_100_000L, 1_400_000L, 1_700_000L, 2_000_000L)) {
            vision.push(measured.lastRadarUs() + age - vision.time, List.of(Scene.BOX), null);
            TrackState held = vision.onlyTrack();
            assertEquals(measured.targetId(), held.targetId());
            assertEquals(VISION_HOLD_ESTIMATE, held.modalityState());
            assertEquals(measured.lastRadarUs(), held.lastRadarUs());
            assertNotNull(held.rangeM());
            assertNotNull(held.rangeUncertaintyM());
            assertTrue("range uncertainty must grow at radar age " + age,
                    held.rangeUncertaintyM() > previousUncertainty);
            previousUncertainty = held.rangeUncertaintyM();
        }
        vision.push(List.of(Scene.BOX), null);
        assertBlind(vision.onlyTrack(), measured);
    }

    @Test
    public void crossModalConflictDoesNotAverageAndRetainsConflictState() throws Exception {
        Scene scene = new Scene();
        TrackState prior = scene.stable(35.0);
        double conflictingRange = 95.0;
        for (int i = 0; i < 4; i++) {
            scene.push(List.of(Scene.BOX), conflictingRange);
            FrameTracks.Observation row = scene.onlyObservation();
            TrackState conflict = row.track();
            assertEquals(prior.canonicalEntityId(), conflict.canonicalEntityId());
            assertEquals(CONFIRMED, conflict.trackPhase());
            assertEquals(CROSS_MODAL_CONFLICT, conflict.modalityState());
            assertEquals("range_jump_conflict", row.radarStatus());
            assertNotNull(row.bbox());
            assertEquals(scene.time, row.cluster().radarSweepTimeUs());
            assertEquals(conflictingRange, row.cluster().rangeM(), 0.1);
            assertEquals(prior.lastRadarUs(), conflict.lastRadarUs());
            assertEquals(prior.rangeM(), conflict.rangeM(), 0.5);
        }
        assertTrue(scene.urgent.isEmpty());
    }

    @Test
    public void dualLossEntersDualCoastReachableWithoutNewRedAlertAndObeysHysteresis() throws Exception {
        Scene scene = new Scene();
        double outsideRedRange = scene.config.redAlertRangeM + 0.25;
        TrackState prior = scene.stable(outsideRedRange);
        assertTrue(prior.rangeM() > scene.config.redAlertRangeM);
        assertTrue(scene.urgent.isEmpty());

        scene.push(400_000, null, null);
        TrackState coast = scene.onlyTrack();
        assertEquals(prior.targetId(), coast.targetId());
        assertEquals(DUAL_COAST_REACHABLE, coast.modalityState());
        assertEquals(prior.lastVisionUs(), coast.lastVisionUs());
        assertEquals(prior.lastRadarUs(), coast.lastRadarUs());
        assertTrue(coast.rangeM() > 0.0);
        assertTrue(coast.rangeUncertaintyM() > prior.rangeUncertaintyM());
        assertTrue(coast.rangeM() - coast.rangeUncertaintyM() < scene.config.redAlertRangeM);
        assertTrue(scene.urgent.isEmpty());

        scene.push(800_000, null, null);
        assertBlind(scene.onlyTrack(), prior);
        assertTrue(scene.urgent.isEmpty());
        assertEquals(RevisionReceipt.APPLIED, assessBlind(scene, scene.onlyTrack(), .9).status());
        scene.push(null, null);
        assertBlind(scene.onlyTrack(), prior);

        for (int i = 0; i < 3; i++) {
            scene.push(List.of(Scene.BOX), outsideRedRange);
            TrackState recovering = scene.onlyTrack();
            assertEquals(prior.targetId(), recovering.targetId());
            assertNotEquals(BIMODAL_CONFIRMED, recovering.modalityState());
        }
        scene.push(List.of(Scene.BOX), outsideRedRange);
        TrackState recovered = scene.onlyTrack();
        assertEquals(BIMODAL_CONFIRMED, recovered.modalityState());
        assertEquals(CONFIRMED, recovered.trackPhase());
        assertEquals(prior.canonicalEntityId(), recovered.canonicalEntityId());
        assertTrue(scene.urgent.isEmpty());
        assertTrue(scene.updates.stream().noneMatch(e -> e.alert() != null && e.alert().active()));

        assertBlindAssessmentDegradesExistingAlert();
    }

    private static void assertBlind(TrackState track, TrackState prior) {
        assertEquals(prior.targetId(), track.targetId());
        assertEquals(prior.canonicalEntityId(), track.canonicalEntityId());
        assertEquals(BLIND_DEGRADED, track.modalityState());
        assertNull(track.rangeM());
        assertNull(track.rangeUncertaintyM());
    }

    private static void assertRadarTrustExpires(Scene scene, TrackState prior) throws Exception {
        Map<String, Object> payload = Map.of("fromUs", scene.time, "untilUs", scene.time + 600_000,
                "modality", "RADAR", "trustScore", .1);
        assertEquals("insufficient_confidence",
                scene.assess(prior, RevisionCommand.SET_MODALITY_TRUST, .69, payload).reason());
        assertEquals(RevisionReceipt.APPLIED,
                scene.assess(prior, RevisionCommand.SET_MODALITY_TRUST, .9, payload).status());
        scene.push(List.of(Scene.BOX), 1.0);
        assertNotEquals(BIMODAL_CONFIRMED, scene.onlyTrack().modalityState());
        assertEquals(prior.lastRadarUs(), scene.onlyTrack().lastRadarUs());
        scene.push(700_000, List.of(Scene.BOX), 16.0);
        for (int i = 0; i < 3; i++) scene.push(List.of(Scene.BOX), 16.0);
        assertEquals(BIMODAL_CONFIRMED, scene.onlyTrack().modalityState());
    }

    private static RevisionReceipt assessBlind(Scene scene, TrackState track, double confidence) throws Exception {
        return scene.assess(track, RevisionCommand.BLIND_ZONE_ASSESS, confidence,
                Map.of("startUs", scene.time, "endUs", scene.time + 900_000, "rangeLowM", 5.0, "rangeHighM", 20.0));
    }

    private static void assertBlindAssessmentDegradesExistingAlert() throws Exception {
        Scene scene = new Scene();
        TrackState prior = scene.stable(15.0);
        assertEquals(1, scene.urgent.size());
        for (int i = 0; i < 3; i++) scene.push(400_000, List.of(Scene.BOX), null);
        TrackState held = scene.onlyTrack();
        assertEquals(VISION_HOLD_ESTIMATE, held.modalityState());
        assertEquals("insufficient_confidence", assessBlind(scene, held, .5).reason());
        assertEquals(RevisionReceipt.APPLIED, assessBlind(scene, held, .9).status());
        var alert = scene.updates.stream().map(SlowSinkEvent::alert)
                .filter(a -> a != null && "blind_zone_assess".equals(a.reason())).findFirst().orElseThrow();
        assertEquals(AlertQuality.DEGRADED, alert.alertQuality());
        assertEquals(AlertTransition.DEGRADED, alert.transition());
        assertNull(alert.rangeM());
        assertNull(alert.rangeUncertaintyM());
        for (int i = 0; i < 2; i++) scene.push(List.of(Scene.BOX), null);
        assertBlind(scene.onlyTrack(), prior);
        assertEquals(1, scene.urgent.size());
    }

    static final class Scene implements FusionEngine.Outputs {
        static final String SCENARIO = "blind-test";
        static final String RUN = "fusion";
        static final DetectionBox BOX = new DetectionBox(0, 0, 200, 100, .99, 0, "ship");
        private static final ObjectMapper JSON = new ObjectMapper();
        final String clip = UUID.randomUUID().toString();
        final FusionConfig config = new FusionConfig();
        final FusionEngine engine;
        final List<FastSinkEvent> urgent = new ArrayList<>();
        final List<SlowSinkEvent> updates = new ArrayList<>();
        FrameTracks latest;
        long time;

        Scene() {
            config.pairingWindowUs = 0;
            config.outOfOrderUs = 0;
            // Let an absent radar source release the next image without sending a synthetic sweep.
            config.idleUs = 100_000;
            engine = new FusionEngine(config, SCENARIO, RUN, clip, 0);
        }

        TrackState stable(double range) throws Exception {
            for (int i = 0; i < 4; i++) push(List.of(BOX), range);
            TrackState track = onlyTrack();
            assertEquals(CONFIRMED, track.trackPhase());
            assertEquals(BIMODAL_CONFIRMED, track.modalityState());
            assertNotNull(track.canonicalEntityId());
            return track;
        }

        void push(List<DetectionBox> boxes, Double range) throws Exception {
            push(200_000, boxes, range);
        }

        void push(long stepUs, List<DetectionBox> boxes, Double range) throws Exception {
            time += stepUs;
            if (range != null) {
                var points = List.of(point(range - .1), point(range), point(range + .1));
                var sweep = new RadarSweepEvent(SCENARIO, RUN, clip, time, time, points);
                engine.accept(new NavInputEvent(null, sweep, null, false), null, this);
            }
            // The frame clock continues when vision detection is unavailable.
            var frame = new ImageFrameEvent(SCENARIO, RUN, clip, time, time, "fixture.jpg");
            var detection = boxes == null ? null
                    : new DetectionResult(SCENARIO, RUN, time, time, boxes, 0, "ok", "fixture");
            engine.accept(new NavInputEvent(frame, null, null, false), detection, this);
            assertNotNull(latest);
            assertEquals(time, latest.eventTimeUs());
        }

        private RadarPoint point(double range) {
            return new RadarPoint(time, range, 0, 0, 0, 0, 20, 0, 0, 0, 50, 50, true);
        }

        FrameTracks.Observation onlyObservation() {
            assertEquals(1, latest.tracks().size());
            return latest.tracks().get(0);
        }

        TrackState onlyTrack() {
            return onlyObservation().track();
        }

        RevisionReceipt assess(TrackState track, String operation, double confidence, Map<String, Object> payload)
                throws Exception {
            String id = track.targetId();
            var scope = new RevisionCommand.RevisionScope(operation, List.of(track.canonicalEntityId()),
                    List.of(id), time, time + 900_000);
            var command = new RevisionCommand(SCENARIO, RUN, id, track.revision(), time, operation, null, clip,
                    UUID.randomUUID().toString(), id, null, null, null, UUID.randomUUID().toString(), scope,
                    null, null, confidence, Map.of(), JSON.valueToTree(payload), List.of(), "blind-test", null);
            return engine.submit(command, this);
        }

        @Override public void tracks(FrameTracks frame) { latest = frame; }
        @Override public void urgent(FastSinkEvent event) { urgent.add(event); }
        @Override public void update(SlowSinkEvent event) { updates.add(event); }
        @Override public void anomaly(AnomalyEvent event) { }
    }
}
