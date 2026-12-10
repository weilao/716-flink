package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.FusionConfig;
import cn.ship716.nav.contract.ImageFrameEvent;
import cn.ship716.nav.contract.RadarSweepEvent;
import cn.ship716.nav.replay.NavInputEvent;
import java.util.List;
import org.junit.Test;
import static org.junit.Assert.*;

public class TemporalAlignerProcessingClockTest {
    @Test public void eventTimeAdvanceCannotMarkIndependentlyArrivingRadarSourceIdle() {
        var aligner = new TemporalAligner(config(), 10_000_000);
        aligner.accept(image(10_000_000, 10_000_000, 0), null);
        aligner.accept(image(12_000_000, 12_000_000, 1), null);
        assertNotNull(aligner.accept(radar(10_100_000, 10_100_000), null).lateRadar());

        var runtime = new TemporalAligner(config(), 10_000_000);
        runtime.accept(image(10_000_000, 10_000_000, 0), null, 1_000_000);
        runtime.accept(image(12_000_000, 12_000_000, 1), null, 1_100_000);
        assertNull(runtime.accept(radar(10_100_000, 10_100_000), null, 1_200_000).lateRadar());
    }

    @Test public void sourceIdleTimeoutUsesProcessingClockAndWatermarksRemainMediaTime() {
        var aligner = new TemporalAligner(config(), 10_000_000);
        aligner.accept(radar(10_000_000, 10_000_000), null, 1_000_000);
        aligner.accept(image(10_000_000, 10_000_000, 0), null, 1_100_000);
        assertEquals(1, aligner.onIdle(2_200_000).size());
    }

    @Test public void boundedLanesWaitForBufferedRadarAndDrainOnlyAtTheExplicitEnd() {
        var aligner = new TemporalAligner(config(), 10_000_000, true);
        aligner.accept(radar(10_000_000, 10_000_000), null, 1_000_000);
        aligner.accept(image(10_300_000, 10_300_000, 0), null, 1_100_000);
        assertTrue(aligner.onIdle(2_200_000).isEmpty());
        aligner.accept(image(10_500_000, 10_500_000, 1), null, 2_300_000);
        var pending = aligner.accept(radar(10_300_000, 10_300_000), null, 2_400_000);
        assertNull(pending.lateRadar());
        var radar = aligner.accept(radar(10_500_000, 10_500_000), null, 2_500_000);
        assertEquals(1, radar.frames().size());
        assertEquals(10_300_000, radar.frames().get(0).sweep().eventTimeUs());
        var tail = aligner.finish(10_500_000, 2_600_000);
        assertEquals(10_500_000, tail.get(0).sweep().eventTimeUs());
    }

    @Test public void orderedInputClosesPairWindowWithoutTheConfiguredDisorderDelay() {
        var config = config();
        config.outOfOrderUs = 200_000;
        var ordered = new TemporalAligner(config, 10_000_000, true);
        var conservative = new TemporalAligner(config, 10_000_000, true);
        for (var a : java.util.List.of(ordered, conservative)) {
            a.accept(image(10_050_000, 10_050_000, 0), null, 1_000_000, a == ordered);
            a.accept(radar(10_040_000, 10_040_000), null, 1_010_000, a == ordered);
            a.accept(image(10_175_000, 10_175_000, 1), null, 1_130_000, a == ordered);
        }
        var sweep = radar(10_185_000, 10_185_000);
        var result = ordered.accept(sweep, null, 1_140_000, true);
        assertEquals(1, result.frames().size());
        assertEquals(10_040_000L, result.frames().get(0).sweep().eventTimeUs());
        assertTrue(conservative.accept(sweep, null, 1_140_000, false).frames().isEmpty());
        assertNull(ordered.accept(sweep, null, 1_141_000, true).lateRadar());
    }

    @Test public void orderedPairClosesWhenBothNearestCandidatesAreKnown() {
        var config = config();
        config.outOfOrderUs = 200_000;
        var aligner = new TemporalAligner(config, 10_000_000, true);
        var earlier = radar(10_030_000, 10_030_000);
        aligner.accept(earlier, null, 1_000_000, true);
        aligner.accept(image(10_050_000, 10_050_000, 0), null, 1_010_000, true);
        aligner.accept(image(10_050_000, 10_050_000, 1), null, 1_011_000, true);
        var after = aligner.accept(radar(10_065_000, 10_065_000), null, 1_015_000, true);
        assertTrue(after.frames().isEmpty());
        var closed = aligner.accept(image(10_092_000, 10_092_000, 2), null, 1_042_000, true);
        assertEquals(2, closed.frames().size());
        for (var frame : closed.frames()) assertEquals(10_065_000L, frame.sweep().eventTimeUs());
    }

    @Test public void certifiedUniqueImageTimeClosesWhenTheRadarPairIsKnown() {
        var config = config();
        config.outOfOrderUs = 200_000;
        long t = 10_050_000;
        var strict = new TemporalAligner(config, 10_000_000, true);
        var ordered = new TemporalAligner(config, 10_000_000, true);
        for (var aligner : java.util.List.of(strict, ordered))
            aligner.accept(radar(t, t), null, 1_000_000, true);
        var frame = image(t, t, 0);
        var selected = strict.accept(frame, null, 1_005_000, true, true);
        assertEquals(1, selected.frames().size());
        assertEquals(t, selected.frames().get(0).sweep().eventTimeUs());
        assertTrue(ordered.accept(frame, null, 1_005_000, true).frames().isEmpty());
    }

    @Test public void runtimeClockIsRebasedAfterCheckpointRestore() throws Exception {
        var aligner = new TemporalAligner(config(), 10_000_000);
        aligner.accept(image(10_000_000, 10_000_000, 0), null, 50_000_000);
        var restored = FusionEngineContinuityTest.copy(aligner);
        assertNull(restored.accept(radar(10_100_000, 10_100_000), null, 100_000).lateRadar());
    }

    private static FusionConfig config() {
        var config = new FusionConfig();
        config.pairingWindowUs = 100_000;
        config.outOfOrderUs = 0;
        config.idleUs = 1_000_000;
        config.lateRadarUs = 5_000_000;
        return config;
    }

    private static NavInputEvent image(long eventTimeUs, long emittedAtUs, int index) {
        return NavInputEvent.image(new ImageFrameEvent("s", "r", "c", eventTimeUs, emittedAtUs, "frame.jpg", index), false);
    }

    private static NavInputEvent radar(long eventTimeUs, long emittedAtUs) {
        return NavInputEvent.radar(new RadarSweepEvent("s", "r", "c", eventTimeUs, emittedAtUs, List.of()));
    }
}