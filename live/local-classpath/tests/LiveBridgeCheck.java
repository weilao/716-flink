package org.example.marine.embedded;

import cn.ship716.nav.cluster.LiveBridge;
import cn.ship716.nav.contract.FusionConfig;
import com.fasterxml.jackson.databind.ObjectMapper;

public final class LiveBridgeCheck {
    private static void check(boolean result, String message) {
        if (!result) throw new AssertionError(message);
    }

    public static void main(String[] args) throws Exception {
        var mapper = new ObjectMapper();
        var cfg = mapper.createObjectNode().put("bounded", false).put("mediaMode", "live")
                .put("liveAdaptiveSampling", true);
        var gate = new LiveBridge(cfg);
        long last = 0;
        int samples = 0;
        for (int i = 1; i <= 200; i++) {
            long t = i * 40_000L;
            if (gate.catchingUp(1_799) && gate.due(last, t)) {
                check(t - last == 240_000 && gate.protect(true, false, 1799, last, t), "bridge lost");
                samples++;
                last = t;
            }
        }
        check(samples == 33 && !gate.catchingUp(499) && gate.catchingUp(500)
                && !gate.protect(true, false, 1800, 0, 240000), "backlog thresholds");
        check(gate.protect(false, false, 1200, 0, 240000)
                && gate.protect(false, true, 250, 0, 240000)
                && !gate.protect(false, false, 250, 0, 240000), "late detector admission");
        var legacy=new LiveBridge(cfg.deepCopy().put("liveBridgeMaxLagMs",12000));
        check(!legacy.expired(1799) && legacy.expired(1800) && !legacy.catchingUp(1800)
                && !legacy.protect(true,true,8000,0,240000), "stale rows still protected");
        var live = mapper.readValue(FastSlowEmbeddedJob.liveFusion(cfg, "{}"), FusionConfig.class);
        live.validate();
        var inspection=mapper.createObjectNode().put("phase","inspection");
        var answer=mapper.createObjectNode().put("verdict","vessel").put("vessel_type","motorboat")
                .put("aspect","side").put("visibility","partial").put("risk_cue","none").put("confidence",.8);
        VisualJournal.validate(answer,inspection);
        for(var invalid:java.util.List.of(answer.deepCopy().put("confidence",1.5),answer.deepCopy().put("operation","MERGE_ENTITY"),
                answer.deepCopy().put("verdict","support"))) {
            try {VisualJournal.validate(invalid,inspection);throw new AssertionError("invalid inspection accepted");}
            catch(IllegalArgumentException expected){}
        }
        check(live.liveIdentityTracking && live.relinkBaseUs == 30_000_000 && live.relinkHardCapUs == 30_000_000
                && live.liveIdentityWaitUs == 2_000_000 && live.visionHoldMaxUs == 4_000_000
                && live.relinkReviewLeaseUs == 8_000_000 && live.minWaterlineBottomRatio == .36
                && live.liveRejectLargeCornerBoxes && live.liveConfirmedAlertsOnly && live.alertRaiseConsecutiveSweeps == 2
                && live.maxOcclusionGapUs == 30_000_000
                && live.trackletCoastUs == 900_000 && live.visionFreshUs == 900_000
                && live.admissionMinDurationUs == 250_000 && live.liveVisualChecks, "live memory");
        check(mapper.readTree(FastSlowEmbeddedJob.liveFusion(cfg.deepCopy().put("liveExtendedRelink", true), "{}"))
                .get("relinkHardCapUs").asLong() == 30_000_000, "explicit extended memory");
        String custom = "{\"relinkBaseUs\":5000000,\"relinkHardCapUs\":6000000}";
        check(mapper.readTree(FastSlowEmbeddedJob.liveFusion(cfg, custom)).get("relinkBaseUs").asLong()
                == 5_000_000, "explicit override");
        var bounded = cfg.deepCopy().put("bounded", true);
        check(new LiveBridge(bounded).intervalUs == 0 && FastSlowEmbeddedJob.liveFusion(bounded, "{}").equals("{}"),
                "bounded replay changed");
        cfg.put("liveExtendedRelink", false).put("liveBridgeIntervalUs", 0);
        check(!new LiveBridge(cfg).catchingUp(5000) && FastSlowEmbeddedJob.liveFusion(cfg, "{}").equals("{}"),
                "live switches");
        var isolated = mapper.readTree(FastSlowEmbeddedJob.liveFusion(cfg.deepCopy().put("liveClipBoundaries",true), "{}"));
        check(isolated.path("liveClipBoundaries").asBoolean() && !isolated.has("liveVisualChecks"),
                "clip isolation must not depend on identity review");
        System.out.println("bridge: 33 observations in 8 s, detector admission and config isolation passed");
    }
}
