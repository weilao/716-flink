package cn.ship716.nav.replay;

import cn.ship716.nav.contract.ImageFrameEvent;
import cn.ship716.nav.contract.RadarSweepEvent;
import java.io.Serializable;
import java.util.Objects;

public record NavInputEvent(ImageFrameEvent frame, RadarSweepEvent sweep, ClipBoundaryEvent boundary,
                            boolean simulateDetectionTimeout) implements Serializable {
    public NavInputEvent {
        if ((frame == null ? 0 : 1) + (sweep == null ? 0 : 1) + (boundary == null ? 0 : 1) != 1
                || simulateDetectionTimeout && frame == null) {
            throw new IllegalArgumentException("Exactly one navigation payload is required");
        }
    }

    public String scenarioId() {
        return frame != null ? frame.scenarioId() : sweep != null ? sweep.scenarioId() : boundary.scenarioId();
    }

    public String runId() {
        return frame != null ? frame.runId() : sweep != null ? sweep.runId() : boundary.runId();
    }

    public String clipId() {
        return frame != null ? frame.clipId() : sweep != null ? sweep.clipId() : boundary.clipId();
    }

    public long eventTimeUs() {
        return frame != null ? frame.eventTimeUs() : sweep != null ? sweep.eventTimeUs() : boundary.eventTimeUs();
    }

    public long emittedAtUs() {
        return frame != null ? frame.emittedAtUs() : sweep != null ? sweep.emittedAtUs() : boundary.emittedAtUs();
    }

    public static NavInputEvent image(ImageFrameEvent frame, boolean timeout) {
        return new NavInputEvent(Objects.requireNonNull(frame), null, null, timeout);
    }

    public static NavInputEvent radar(RadarSweepEvent sweep) {
        return new NavInputEvent(null, Objects.requireNonNull(sweep), null, false);
    }

    public static NavInputEvent boundary(ClipBoundaryEvent boundary) {
        return new NavInputEvent(null, null, Objects.requireNonNull(boundary), false);
    }
}
