package cn.ship716.nav.cluster;

import cn.ship716.nav.contract.EntityIdentity.TrackPhase;
import cn.ship716.nav.contract.TrackState;
import cn.ship716.nav.fusion.FrameTracks;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.List;

public final class LiveSamplingCheck {
    private static final String RUN = "test-run";
    private static final String CLIP = "test-clip";

    private static void check(boolean ok, String message) {
        if (!ok) throw new AssertionError(message);
    }

    private static FrameTracks frame(long us, String backend, TrackPhase phase, int misses, double vx) {
        var track = new TrackState("s", RUN, "track/1", us, 500, 500, 60, 36, vx, 0, null, null,
                3, misses, CLIP, null, 0, null, null, 0, phase, null, null, us - misses * 160_000L, null);
        return new FrameTracks("s", RUN, CLIP, us, us, 1, "image", null,
                backend.equals("live-coast") ? "skipped" : "ok",
                phase == null ? List.of() : List.of(new FrameTracks.Observation(track, null, null, "")),
                116d, backend, null);
    }

    public static void main(String[] args) throws Exception {
        var cfg = new ObjectMapper().createObjectNode().put("bounded", false).put("mediaMode", "live")
                .put("liveAdaptiveSampling", true);
        check(LiveSamplingQuality.enabled(cfg), "live default");
        check(LiveAdaptiveFrameGate.capacityStride(2,2,2,83_334,1,60)==2
                && LiveAdaptiveFrameGate.capacityStride(2,2,2,83_334,1,115)==3
                && LiveAdaptiveFrameGate.capacityStride(2,1,1,41_667,.5,115)==1
                && LiveAdaptiveFrameGate.capacityStride(4,4,4,166_668,1,200)==4, "detector budget");
        var adaptive=new LiveAdaptiveFrameGate(cfg.deepCopy().put("runId",RUN), null);
        check(adaptive.choose(true,1,1800,false)==LiveAdaptiveFrameGate.Action.EXPIRED
                && adaptive.choose(false,4,8000,true)==LiveAdaptiveFrameGate.Action.EXPIRED
                && adaptive.choose(true,1,499,false)==LiveAdaptiveFrameGate.Action.INFER,"age before first frame");
        var frame=new cn.ship716.nav.contract.ImageFrameEvent("s",RUN,CLIP,120000,120000,"sample.jpg",3);
        var envelope=new cn.ship716.nav.fusion.FastLaneEnvelope(41,
                cn.ship716.nav.replay.NavInputEvent.image(frame,false),null,true,true);
        var marker=LiveBridge.skipped(org.apache.flink.api.java.tuple.Tuple3.of("s",RUN,""),envelope);
        var decoded=cn.ship716.nav.fusion.FastLaneEnvelope.decode(KafkaSupport.JSON,marker.f2);
        check(decoded.seq()==41 && "live-admission".equals(decoded.detection().backend())
                && "live_frame_skipped".equals(decoded.detection().status()),"aged in detector queue");
        check(!LiveSamplingQuality.enabled(cfg.deepCopy().put("bounded", true))
                && !LiveSamplingQuality.enabled(cfg.deepCopy().put("liveQualitySampling", false)),
                "offline/legacy isolation");
        var gate = new LiveSamplingQuality(RUN, 140);
        gate.reset(CLIP);
        var ok = "live-sampled-onnx";
        var confirmed = TrackPhase.CONFIRMED;
        LiveSamplingQuality.observe(frame(100_000, ok, confirmed, 1, 0));
        LiveSamplingQuality.observe(frame(140_000, "live-coast", confirmed, 2, 0));
        check(gate.stride(CLIP, 180_000, 4, 180, 8) == 4, "one true miss plus coast");
        LiveSamplingQuality.observe(frame(260_000, ok, confirmed, 2, 0));
        check(gate.stride(CLIP, 300_000, 4, 300, 8) == 1, "second true miss");
        check(gate.stride(CLIP, 300_000, 4, 300, 140) == 4, "old frame");
        check(LiveSamplingQuality.pairMotion(3, 10_000, 9, 260_000)
                && LiveSamplingQuality.pairMotion(3, 10_000, 10, 510_000)
                && !LiveSamplingQuality.pairMotion(3, 10_000, 4, 510_001)
                && !LiveSamplingQuality.pairMotion(3, 10_000, 3, 120_000)
                && !LiveSamplingQuality.pairMotion(3, 10_000, 9, 10_000), "camera time bound");
        check(gate.stride(CLIP, 900_000, 4, 900, 8) == 4, "stale feedback");
        gate.admitted(300, 146, true);
        check(gate.stride(CLIP, 340_000, 4, 340, 45) == 4, "queue plus age");
        LiveSamplingQuality.observe(frame(420_000, ok, confirmed, 3, 0));
        check(gate.stride(CLIP, 460_000, 4, 460, 8) == 4, "no indefinite missing burst");
        LiveSamplingQuality.observe(frame(580_000, "live-bridge-onnx", confirmed, 0, 210));
        check(gate.stride(CLIP, 620_000, 4, 620, 8) == 2, "motion on real bridge measurement");
        LiveSamplingQuality.observe(frame(660_000, ok, TrackPhase.TENTATIVE, 0, 0));
        check(gate.stride(CLIP, 700_000, 4, 700, 8) == 1, "tentative target");
        gate.admitted(700, 146, true);
        check(gate.stride(CLIP, 860_000, 4, 860, 8) == 4, "bounded burst");
        check(gate.stride(CLIP, 1_140_000, 4, 1_140, 8) == 1, "burst budget refilled");
        LiveSamplingQuality.observe(frame(1_180_000, ok, confirmed, 0, 0));
        LiveSamplingQuality.observe(frame(1_160_000, ok, TrackPhase.TENTATIVE, 0, 0));
        check(gate.stride(CLIP, 1_220_000, 4, 1_220, 8) == 4, "stable, ignoring late feedback");
        LiveSamplingQuality.observe(frame(1_340_000, ok, null, 0, 0));
        check(gate.stride(CLIP, 1_380_000, 4, 1_380, 8) == 4, "empty scene");
        gate.reset("next");
        LiveSamplingQuality.observe(frame(1_500_000, ok, confirmed, 2, 0));
        check(gate.stride("next", 1_540_000, 4, 1_540, 8) == 4, "previous clip");
        gate.reset(CLIP);
        gate.close();
        LiveSamplingQuality.observe(frame(1_660_000, ok, confirmed, 2, 0));
        check(gate.stride(CLIP, 1_700_000, 4, 1_700, 8) == 4, "closed gate");
        System.out.println("live sampling: real misses, motion, new targets, load and isolation passed");
    }
}
