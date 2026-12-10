package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.*;
import cn.ship716.nav.replay.NavInputEvent;
import org.junit.Test;
import java.util.ArrayList;
import java.util.List;
import static org.junit.Assert.*;

public class JointRadarAssociationTest {
    @Test
    public void crossingTracksKeepExclusiveRangeEvidenceAndCoastWithoutProjection() throws Exception {
        var config = new FusionConfig();
        config.independentRadarAssociation = true;
        config.extendedRadarTargetAssociation = false;
        config.outOfOrderUs = config.pairingWindowUs = 0;
        var engine = new FusionEngine(config, "s", "r", "crossing", 0);
        var output = new Capture();
        for (int step = 0; step < 5; step++) {
            long time = 100_000L * (step + 1);
            double left = 58 + step * 9, right = 142 - step * 9;
            push(engine, output, time, List.of(box(left), box(right)), points(time, left, right));
        }
        var near = output.frame.tracks().stream().filter(o -> o.cluster() != null && o.cluster().rangeM() < 25).findFirst().orElseThrow();
        var far = output.frame.tracks().stream().filter(o -> o.cluster() != null && o.cluster().rangeM() > 25).findFirst().orElseThrow();
        assertNotEquals(near.associationExplanation().radarClusterIndex(), far.associationExplanation().radarClusterIndex());
        assertEquals("JOINT_INDEPENDENT_RADAR", near.associationExplanation().method());
        assertTrue(near.associationExplanation().terms().containsKey("rangeMahalanobis"));
        assertFalse(near.associationExplanation().terms().containsKey("radialVelocity"));

        push(engine, output, 600_000, List.of(box(112), box(88)), points(600_000, 112, 88));
        var swapped = output.frame.tracks().stream().filter(o -> o.track().targetId().equals(near.track().targetId())).findFirst().orElseThrow();
        assertEquals(18.1, swapped.cluster().rangeM(), 0.01);
        assertEquals(88, (swapped.bbox().x1() + swapped.bbox().x2()) / 2, 0.01);
        var farSwapped = output.frame.tracks().stream()
                .filter(o -> o.track().targetId().equals(far.track().targetId())).findFirst().orElseThrow();
        assertEquals(42.1, farSwapped.cluster().rangeM(), 0.01);
        assertEquals(112, (farSwapped.bbox().x1() + farSwapped.bbox().x2()) / 2, 0.01);

        push(engine, output, 700_000, List.of(), points(700_000, Double.NaN, Double.NaN));
        var coast = output.frame.tracks().stream().filter(o -> o.track().targetId().equals(near.track().targetId())).findFirst().orElseThrow();
        assertTrue(coast.snapshot().coverage().radar().usable());
        assertNull(coast.cluster().u());
        assertNull(coast.snapshot().measuredBox());
        assertFalse(coast.associationExplanation().terms().containsKey("visionRadarProjection"));
        push(engine, output, 900_000, List.of(), List.of());
        var prediction = output.frame.tracks().stream().filter(o -> o.track().targetId().equals(near.track().targetId())).findFirst().orElseThrow();
        assertEquals("no_independent_cluster", prediction.associationExplanation().unmatchedReason());
        assertTrue(prediction.radarPrediction().rangeVarianceM2() > coast.snapshot().covariance().rangeVarianceM2());
    }

    private static DetectionBox box(double x) { return new DetectionBox(x - 18, 32, x + 18, 68, .95, 0, "boat"); }

    private static List<RadarPoint> points(long time, double a, double b) {
        var points = new ArrayList<RadarPoint>();
        for (int i = 0; i < 2; i++) {
            points.add(point(time, 18 + i * .2, -6 + i * .1, a));
            points.add(point(time, 42 + i * .2, 5 + i * .1, b));
        }
        return points;
    }

    private static RadarPoint point(long time, double range, double azimuth, double u) {
        return new RadarPoint(time, range, 99, Double.NaN, azimuth, 0, 20, 0, 0, 0,
                u, Double.isFinite(u) ? 50 : Double.NaN, Double.isFinite(u));
    }

    private static void push(FusionEngine engine, Capture output, long time, List<DetectionBox> boxes,
                             List<RadarPoint> points) throws Exception {
        var radar = new RadarSweepEvent("s", "r", "crossing", time, time, points);
        var image = new ImageFrameEvent("s", "r", "crossing", time, time, "frame.jpg");
        engine.accept(NavInputEvent.radar(radar), null, output);
        engine.accept(NavInputEvent.image(image, false), new DetectionResult("s", "r", time, time, boxes, 0, "ok", "fixture"), output);
    }

    private static final class Capture implements FusionEngine.Outputs {
        FrameTracks frame;
        public void tracks(FrameTracks value) { frame = value; }
        public void urgent(FastSinkEvent value) {}
        public void anomaly(AnomalyEvent value) {}
        public void update(SlowSinkEvent value) {}
    }
}
