package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.RadarPoint;
import cn.ship716.nav.contract.RadarSweepEvent;
import cn.ship716.nav.contract.FusionConfig;
import org.junit.Test;

import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class RadarBackgroundModelTest {
    @Test
    public void persistentCellIsAnnotatedButRawPointAndVelocitySemanticsArePreserved() {
        RadarBackgroundModel model = new RadarBackgroundModel();
        List<RadarBackgroundModel.Assessment> assessment = List.of();
        for (int frame = 0; frame < 20; frame++) {
            // compVelocity deliberately differs from Doppler; neither is a stationary hard gate.
            RadarPoint point = new RadarPoint(frame * 250_000L, 25.0, 3.5, 0.0,
                    12.0, 0.0, 10.0, 1.0, 2.0, 0.0, 120.0, 80.0, false);
            assessment = model.observe(new RadarSweepEvent("s", "r", "c", frame * 250_000L,
                    frame * 250_000L, List.of(point)));
            assertEquals(1, assessment.size()); // assessment annotates; it never deletes the source point
        }
        assertEquals("PERSISTENT_BACKGROUND_CANDIDATE", assessment.get(0).label());
        assertTrue(assessment.get(0).backgroundProbability() >= 0.72);
    }

    @Test
    public void invalidAndOutOfOrderSweepsDoNotCreateFalseBackgroundEvidence() {
        RadarBackgroundModel model = new RadarBackgroundModel();
        RadarPoint invalid = new RadarPoint(1, Double.NaN, Double.NaN, Double.NaN,
                Double.NaN, Double.NaN, Double.NaN, Double.NaN, Double.NaN, Double.NaN,
                Double.NaN, Double.NaN, false);
        assertEquals("INVALID", model.observe(new RadarSweepEvent("s", "r", "c", 10, 10,
                List.of(invalid))).get(0).label());
        assertTrue(model.observe(new RadarSweepEvent("s", "r", "c", 9, 9, List.of(invalid))).isEmpty());
    }

    @Test
    public void fullSweepClusteringDoesNotRequireImageFovMembership() {
        FusionConfig config = new FusionConfig();
        config.minimumClusterPoints = 2;
        RadarBoxClusterer clusterer = new RadarBoxClusterer(config);
        List<RadarPoint> points = List.of(
                new RadarPoint(1, 30.0, 1.0, Double.NaN, 5.0, 0.0, 8.0,
                        Double.NaN, Double.NaN, 0.0, Double.NaN, Double.NaN, false),
                new RadarPoint(1, 30.2, 1.1, Double.NaN, 5.1, 0.0, 9.0,
                        Double.NaN, Double.NaN, 0.0, Double.NaN, Double.NaN, false));
        var clusters = clusterer.clusterSweep(new RadarSweepEvent("s", "r", "c", 1, 1, points));
        assertEquals(1, clusters.size());
        assertEquals(2, clusters.get(0).pointCount());
    }
    @Test
    public void suppressionUsesSweepOccupancyAndKeepsMovingAndUnknownVelocityReturns() {
        var model = new RadarBackgroundModel();
        var clusterer = new RadarBoxClusterer(new FusionConfig());
        RadarSweepEvent sweep = null;
        List<RadarBackgroundModel.Assessment> scored = List.of();
        for (int i = 0; i < 22; i++) {
            long time = i * 250_000L;
            sweep = new RadarSweepEvent("s", "r", "c", time, time, List.of(
                    point(time, 30, 20, Double.NaN), point(time, 30.2, 20.1, Double.NaN),
                    point(time, 8 + i * 0.8, -12, Double.NaN), point(time, 8.2 + i * 0.8, -12.1, Double.NaN)));
            scored = model.observe(sweep);
            assertEquals(scored, model.observe(sweep));
        }
        assertEquals(4, sweep.points().size());
        assertEquals(2, clusterer.clusterSweep(sweep, scored, false).size());
        var active = clusterer.clusterSweep(sweep, scored, true);
        assertEquals(1, active.size());
        assertEquals(List.of(2, 3), active.get(0).pointIndices());
        assertEquals(null, active.get(0).compVelocityMps());
        assertEquals(null, active.get(0).u());
        assertEquals(null, active.get(0).v());
        assertTrue(active.get(0).quality() > 0);
        assertTrue(active.get(0).maxRangeM() > active.get(0).minRangeM());
        assertTrue(active.get(0).rangeVarianceM2() > 0);
    }

    @Test
    public void densityDoesNotMergeDisconnectedPixelProjectionsOrLoseAngleWrap() {
        var clusterer = new RadarBoxClusterer(new FusionConfig());
        var sweep = new RadarSweepEvent("s", "r", "c", 1, 1, List.of(
                point(1, 28, 179.9, 2), point(1, 28.1, -179.9, 2), point(1, 33, -179.9, 2)));
        var clusters = clusterer.clusterSweep(sweep);
        assertEquals(1, clusters.size());
        assertEquals(List.of(0, 1), clusters.get(0).pointIndices());
        assertTrue(Math.abs(clusters.get(0).bearingDeg()) > 179);
    }

    @Test public void separatesRadialChainsAndAcceptsSparseLocalReturns() {
        var config = new FusionConfig();
        var points = java.util.stream.DoubleStream.of(20, 20.4, 21.8, 23.3, 23.7, 42, 43.6)
                .mapToObj(range -> point(1, range, 0, Double.NaN)).toList();
        var clusters = new RadarBoxClusterer(config).clusterSweep(new RadarSweepEvent("s", "r", "c", 1, 1, points));
        assertTrue(clusters.stream().allMatch(cluster -> cluster.valid(config)));
        assertTrue(clusters.stream().anyMatch(cluster -> cluster.pointIndices().containsAll(List.of(0, 1))));
        assertTrue(clusters.stream().anyMatch(cluster -> cluster.pointIndices().equals(List.of(5, 6))));
    }

    @Test public void protectsTrackSupportedCellsWhileContinuingToSuppressStaticNeighbors() {
        var model = new RadarBackgroundModel();
        List<RadarBackgroundModel.Assessment> rows = List.of();
        for (int i = 0; i < 24; i++) {
            long time = i * 250_000L;
            var sweep = new RadarSweepEvent("s", "r", "c", time, time, List.of(
                    point(time, 30 + i * 0.02, 0, Double.NaN), point(time, 30, 10, Double.NaN)));
            rows = model.observe(sweep, p -> time >= 5_000_000 && p.azimuthDeg() == 0);
        }
        assertEquals("TRACK_SUPPORTED_FOREGROUND", rows.get(0).label());
        assertEquals("PERSISTENT_BACKGROUND_CANDIDATE", rows.get(1).label());
    }

    private static RadarPoint point(long time, double range, double bearing, double velocity) {
        return new RadarPoint(time, range, Double.NaN, velocity, bearing, 0, 12,
                Double.NaN, Double.NaN, Double.NaN, Double.NaN, Double.NaN, false);
    }
}
