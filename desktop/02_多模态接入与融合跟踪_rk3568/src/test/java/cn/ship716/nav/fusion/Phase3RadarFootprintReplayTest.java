package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.*;
import cn.ship716.nav.replay.NavInputEvent;
import org.junit.Test;
import java.util.List;
import static org.junit.Assert.*;

public class Phase3RadarFootprintReplayTest {
    @Test public void boundedNeighborCheckMatchesReferenceAtThresholds() {
        var random = new java.util.Random(17L);
        for (int sample = 0; sample < 2000; sample++) {
            double bearing = random.nextDouble() * Math.PI * 2;
            double distance = 1.65 + random.nextDouble() * 2.35;
            double dx = distance * Math.cos(bearing);
            double dz = distance * Math.sin(bearing);
            double exact = Math.hypot(dx, dz);
            for (double bound : new double[]{Math.nextDown(exact), exact, Math.nextUp(exact), 1.65, 4.0})
                assertEquals(Math.hypot(dx, dz) <= bound, RadarBoxClusterer.withinRadius(dx, dz, bound));
        }
    }

    @Test public void independentDefaultsKeepLocalSubclustersAndAssignOneFootprintPerVessel() throws Exception {
        var config = new FusionConfig();
        assertTrue(config.independentRadarAssociation);
        assertTrue(config.usesRadarTargetObservation());
        var engine = engine(config);
        var capture = new Capture();
        long t = 100_000;
        push(engine, capture, t, List.of(box(20, 100, "ship"), box(104, 138, "boat")), List.of(
                point(t, 14, -12, 45), point(t, 14.2, -12.2, 47),
                point(t, 17.9, -14, 80), point(t, 18.1, -13.9, 82),
                point(t, 16, 10, 118), point(t, 16.1, 10.1, 120)));
        t += 100_000;
        push(engine, capture, t, List.of(box(20, 100, "ship"), box(104, 138, "boat")), List.of(
                point(t, 14, -12, 45), point(t, 14.2, -12.2, 47),
                point(t, 17.9, -14, 80), point(t, 18.1, -13.9, 82),
                point(t, 16, 10, 118), point(t, 16.1, 10.1, 120)));
        var rows = capture.frame.tracks();
        assertEquals(2, rows.size());
        var ship = rows.get(0).radarTargetObservation();
        var boat = rows.get(1).radarTargetObservation();
        assertEquals(List.of(0, 1, 2, 3), ship.pointIndices());
        assertEquals(List.of(4, 5), boat.pointIndices());
        assertEquals(2, ship.subclusters().size());
        assertEquals(1, boat.subclusters().size());
        assertNotNull(ship.primaryClusterRef());
        assertNotNull(rows.get(0).cluster());
        assertTrue(ship.footprintCovariance().zz() > 3);
        assertTrue(capture.frame.radarClusters().stream().allMatch(c -> c.widthM() <= config.clusterWidthM));
    }

    @Test public void crossBoxSubclusterIsSharedAndNeverSuppliesExclusivePointOrNewRangeReference() throws Exception {
        var engine = engine(new FusionConfig());
        var capture = new Capture();
        long t = 100_000;
        push(engine, capture, t, List.of(box(20, 77, "ship"), box(65, 118, "boat")), List.of(
                point(t, 14, 1, 62), point(t, 14.2, 1, 85)));
        assertEquals(2, capture.frame.tracks().size());
        for (var row : capture.frame.tracks()) {
            var footprint = row.radarTargetObservation();
            assertEquals(RadarTargetObservation.Status.shared_unresolved, footprint.status());
            assertTrue(footprint.pointIndices().isEmpty());
            assertNull(footprint.rangeReferenceM());
            assertEquals(List.of(0, 1), footprint.subclusters().get(0).pointIndices());
        }
    }

    @Test public void confirmedStationaryCellSurvivesTwentyVisionMissesAndReleasesAfterDistinctVacantSweeps() {
        var radar = new RadarBackgroundModel();
        long t = 2_500_000;
        for (int i = 1; i <= 25; i++) radar.observe(sweep(i * 100_000L, List.of(point(i * 100_000L, 17, 4, 40))));
        assertTrue(radar.observe(sweep(t, List.of(point(t, 17, 4, 40)))).get(0).staticClutterProbability() > .6);
        radar.confirmFootprint("ship", sweep(t, List.of(point(t, 17, 4, 40))), List.of(0));
        for (int i = 1; i <= 22; i++) {
            t += 100_000;
            var assessment = radar.observe(sweep(t, List.of(point(t, 17, 4, 40)))).get(0);
            assertEquals(1, assessment.confirmedTargetOccupancy(), 0);
            assertEquals(0, assessment.backgroundProbability(), 0);
        }
        for (int i = 1; i <= 4; i++) {
            t += 100_000;
            var vacant = sweep(t, List.of(point(t, 19, 4, 80)));
            var state = radar.observe(vacant).get(0);
            assertEquals(1 - i / 5.0, state.confirmedTargetOccupancy(), 1e-9);
            assertEquals(state, radar.observe(vacant).get(0));
        }
        t += 100_000;
        assertEquals(0, radar.observe(sweep(t, List.of(point(t, 19, 4, 80)))).get(0).confirmedTargetOccupancy(), 0);
        for (int i = 0; i < 25; i++) {
            t += 100_000;
            var state = radar.observe(sweep(t, List.of(point(t, 17, 4, 40)))).get(0);
            if (i == 24) assertTrue(state.backgroundProbability() > .6);
        }
    }

    @Test public void sparseUncontestedForegroundSurvivesNearbyPersistentClutterWithoutClaimingIt() throws Exception {
        var engine = engine(new FusionConfig());
        var capture = new Capture();
        for (int i = 1; i <= 25; i++) {
            long t = i * 100_000L;
            push(engine, capture, t, List.of(), List.of(point(t, 17, 4, 160), point(t, 17.3, 4, 163)));
        }
        long t = 2_600_000;
        push(engine, capture, t, List.of(box(20, 75, "boat")), List.of(
                point(t, 17, 4, 160), point(t, 17.3, 4, 163), point(t, 22, -10, 45)));
        assertTrue(capture.frame.tracks().get(0).radarTargetObservation().pointIndices().isEmpty());
        t += 100_000;
        push(engine, capture, t, List.of(box(20, 75, "boat")), List.of(
                point(t, 17, 4, 160), point(t, 17.3, 4, 163), point(t, 22.2, -10, 45)));
        var footprint = capture.frame.tracks().get(0).radarTargetObservation();
        assertEquals(List.of(2), footprint.pointIndices());
        assertEquals(3, capture.frame.radarPointAssessments().size());
        assertTrue(capture.frame.radarPointAssessments().get(0).staticClutterProbability() > .6);
        assertNull(footprint.rangeReferenceM());
    }

    private static FusionEngine engine(FusionConfig config) {
        config.outOfOrderUs = config.pairingWindowUs = 0;
        return new FusionEngine(config, "s", "r", "clip", 0);
    }
    private static DetectionBox box(double left, double right, String kind) {
        return new DetectionBox(left, 20, right, 80, .97, "ship".equals(kind) ? 1 : 0, kind);
    }
    @Test public void preparedSweepPreservesBackgroundSuppressionAndClusterDetails() {
        var config = new FusionConfig();
        config.minimumClusterPoints = 2;
        long time = 10_000_000L;
        var sample = sweep(time, List.of(point(time, 17, 0, 101),
                point(time, 17.1, 0.2, 102), point(time, 17.2, 0.4, 103),
                point(time, 25, 8, 203), point(time, 25.1, 8.1, 204)));
        var assessment = List.of(
                new RadarBackgroundModel.Assessment(1, 0.91, "PERSISTENT_BACKGROUND_CANDIDATE"),
                new RadarBackgroundModel.Assessment(3, 0.412, "UNKNOWN"));
        var clusterer = new RadarBoxClusterer(config);
        var prepared = clusterer.prepareRadar(sample);
        for (boolean suppress : List.of(false, true)) {
            var expected = clusterer.clusterSweepAndBackground(sample, assessment, suppress);
            assertFalse(expected.shadow().isEmpty());
            assertEquals(expected, clusterer.clusterSweepAndBackground(prepared, assessment, suppress));
        }
    }

    @Test public void radarArrivalPacketPreservesTheSweepAndPreparedClustering() throws Exception {
        var config = new FusionConfig();
        config.minimumClusterPoints = 2;
        long time = 10_000_000L;
        var sample = sweep(time, List.of(point(time, 17, 0, 101), point(time, 17.1, 0.2, 102),
                point(time, 17.2, 0.4, 103)));
        var received = RadarArrivalCodec.decode(RadarArrivalCodec.encode(sample, true, config));
        assertEquals(sample, received.sweep());
        assertTrue(received.ordered());
        var clusterer = new RadarBoxClusterer(config);
        var expected = clusterer.clusterSweepAndBackground(sample, List.of(), false);
        assertFalse(expected.shadow().isEmpty());
        assertEquals(expected, clusterer.clusterSweepAndBackground(received.prepared(), List.of(), false));
    }

    @Test public void radarLocalHandoffPreservesReplayAfterACacheMiss() throws Exception {
        long time = 10_000_000L;
        var sample = sweep(time, List.of(point(time, 17, 0, 101), point(time, 17.1, 0.2, 102),
                point(time, 17.2, 0.4, 103)));
        var mapper = new com.fasterxml.jackson.databind.ObjectMapper();
        String packet = RadarArrivalCodec.prepareLocal(mapper.writeValueAsString(NavInputEvent.radar(sample)),
                true, new FusionConfig());
        var local = RadarArrivalCodec.decodeLocal(packet);
        assertEquals(sample, local.sweep());
        assertTrue(local.ordered());
        assertNotNull(local.prepared());
        var replay = RadarArrivalCodec.decodeLocal(packet);
        assertEquals(sample, replay.sweep());
        assertTrue(replay.ordered());
        assertNull(replay.prepared());
    }

    private static RadarPoint point(long t, double range, double bearing, double u) {
        return new RadarPoint(t, range, 0, Double.NaN, bearing, 0, 30, 0, 0, 0, u, 50, true);
    }
    private static RadarSweepEvent sweep(long t, List<RadarPoint> points) {
        return new RadarSweepEvent("s", "r", "clip", t, t, points);
    }
    private static void push(FusionEngine engine, Capture capture, long t, List<DetectionBox> boxes,
                             List<RadarPoint> points) throws Exception {
        engine.accept(NavInputEvent.radar(sweep(t, points)), null, capture);
        var frame = new ImageFrameEvent("s", "r", "clip", t, t, "frame.jpg");
        engine.accept(NavInputEvent.image(frame, false), new DetectionResult("s", "r", t, t, boxes, 0, "ok", "test"), capture);
    }
    private static final class Capture implements FusionEngine.Outputs {
        FrameTracks frame;
        public void tracks(FrameTracks value) { frame = value; }
        public void urgent(FastSinkEvent value) {}
        public void anomaly(AnomalyEvent value) {}
        public void update(SlowSinkEvent value) {}
    }
}
