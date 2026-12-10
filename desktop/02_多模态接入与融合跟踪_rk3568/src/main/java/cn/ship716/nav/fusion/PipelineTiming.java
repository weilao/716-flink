package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.RadarSweepEvent;
import cn.ship716.nav.replay.NavInputEvent;
import jdk.jfr.Event;
import jdk.jfr.Label;
import jdk.jfr.Name;
import jdk.jfr.StackTrace;

/** Records stage handoff clocks when a TaskManager flight recording is active. */
public final class PipelineTiming {
    @Name("cn.ship716.PipelineStage")
    @Label("Navigation pipeline stage")
    @StackTrace(false)
    public static final class Stage extends Event {
        public String runId;
        public String stage;
        public long eventTimeUs;
        public long wallTimeUs;
        public int frameIndex;
    }

    private PipelineTiming() {}

    public static void image(String stage, NavInputEvent event) {
        var frame = event.frame();
        if (frame != null) mark(stage, event.runId(), frame.eventTimeUs(), frame.frameIndex(), wallTimeUs());
    }

    public static long wallTimeUs() {
        return System.currentTimeMillis() * 1_000L;
    }

    static void radar(String stage, RadarSweepEvent sweep, long wallTimeUs) {
        mark(stage, sweep.runId(), sweep.eventTimeUs(), -1, wallTimeUs);
    }

    private static void mark(String name, String run, long eventTime, int frame, long wallTime) {
        var event = new Stage();
        if (!event.isEnabled()) return;
        event.stage = name;
        event.runId = run;
        event.eventTimeUs = eventTime;
        event.wallTimeUs = wallTime;
        event.frameIndex = frame;
        event.commit();
    }
}
