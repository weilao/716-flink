package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.*;
import cn.ship716.nav.replay.NavInputEvent;
import java.util.List;

/** A merged detection, a short glimpse of one hull, nested detections and a clean split. */
public final class LiveHullSplitCheck implements FusionEngine.Outputs {
    private final FusionEngine engine;
    private FrameTracks latest;
    private int index;

    private LiveHullSplitCheck() {
        var cfg = new FusionConfig();
        cfg.liveIdentityTracking = true;
        cfg.pairingWindowUs = cfg.outOfOrderUs = 0;
        cfg.trackletCoastUs = 800_000;
        cfg.validate();
        engine = new FusionEngine(cfg, "multi", "live", "crossing", 0);
    }

    private FrameTracks send(DetectionBox... boxes) throws Exception {
        long us = ++index * 40_000L;
        boolean sampled = index % 4 == 1;
        var image = new ImageFrameEvent("multi","live","crossing",us,us,"test.jpg",index);
        engine.accept(NavInputEvent.image(image,false), new DetectionResult("multi","live",us,us,
                List.of(boxes),0,sampled?"ok":"skipped",sampled?"live-sampled-onnx":"live-coast"),this);
        engine.onIdle(this);
        if (latest.frameIndex() != index) throw new AssertionError("missing frame");
        return latest;
    }

    private FrameTracks measure(DetectionBox... boxes) throws Exception {
        if (index > 0) for (int i = 0; i < 3; i++) send();
        return send(boxes);
    }

    private static DetectionBox box(int start, int end) {
        return new DetectionBox(start, 340, end, 420, .87, 0, "boat");
    }

    private static long number(FrameTracks frame, DetectionBox box) {
        return frame.tracks().stream().filter(o -> o.snapshot().measuredBox() != null
                        && box.equals(o.snapshot().measuredBox().box()))
                .findFirst().orElseThrow(() -> new AssertionError("observation disappeared"))
                .track().operatorNumber();
    }

    private void split(boolean right, boolean anchor) throws Exception {
        var wide = box(280, 820);
        var own = right ? box(520, 820) : box(280, 580);
        var other = right ? box(280, 535) : box(565, 820);
        for (int i = 0; i < 4; i++) measure(wide);
        long initial = number(latest, wide);
        if (initial <= 0) throw new AssertionError("unconfirmed fixture");
        measure(anchor ? own : wide);
        for (int i = 0; i < 5; i++) measure(wide);
        var nested = measure(wide, own);
        if (number(nested, anchor ? own : wide) != initial || number(nested, anchor ? wide : own) == initial)
            throw new AssertionError("unjustified or missed nested reassignment");
        if (!anchor) return;
        measure(own, wide);
        for (int i = 0; i < 4; i++) {
            var separated = i % 2 == 0 ? measure(other, own) : measure(own, other);
            if (number(separated, own) != initial || number(separated, other) == initial)
                throw new AssertionError("wrong owner after separation");
        }
        if (number(latest, other) <= 0) throw new AssertionError("second ship not confirmed");
    }

    public static void main(String[] args) throws Exception {
        for (boolean right : new boolean[]{false, true})
            for (boolean anchor : new boolean[]{false, true}) new LiveHullSplitCheck().split(right, anchor);
        System.out.println("nested hulls: both edges, no-reference controls and reversed order passed");
    }
    @Override public void tracks(FrameTracks frame) { latest = frame; }
    @Override public void urgent(FastSinkEvent event) {}
    @Override public void anomaly(AnomalyEvent event) {}
    @Override public void update(SlowSinkEvent event) {}
}
