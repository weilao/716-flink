package cn.ship716.nav.cluster;

import com.fasterxml.jackson.databind.JsonNode;
import cn.ship716.nav.contract.DetectionResult;
import cn.ship716.nav.fusion.FastLaneEnvelope;
import org.apache.flink.api.java.tuple.Tuple3;
import java.io.Serializable;

/** Wall time selects backlog mode. Camera event time spaces real observations within it. */
public final class LiveBridge implements Serializable {
    private static final long serialVersionUID = 1L;
    public final long intervalUs, maxLagMs, catchupMs;

    public LiveBridge(JsonNode cfg) {
        boolean enabled = !cfg.path("bounded").asBoolean(true)
                && "live".equals(cfg.path("mediaMode").asText())
                && cfg.path("liveAdaptiveSampling").asBoolean(false);
        intervalUs = enabled ? cfg.path("liveBridgeIntervalUs").asLong(240_000) : 0;
        catchupMs = cfg.path("liveCatchupLagMs").asLong(500);
        // liveBridgeMaxLagMs used to extend only the camera horizon to 12 s.
        maxLagMs = cfg.path("liveDropLagMs").asLong(1800);
        if (intervalUs < 0 || intervalUs > 300_000 || (enabled && (catchupMs < 0 || maxLagMs <= catchupMs)))
            throw new IllegalArgumentException("Invalid live bridge interval or maximum backlog");
    }

    public boolean expired(long ageMs) { return ageMs >= maxLagMs; }

    /** Once a sequence has been assigned the merger must see it, even if no frame is emitted. */
    public static Tuple3<String,String,String> skipped(Tuple3<String,String,String> row, FastLaneEnvelope envelope)
            throws Exception {
        var f=envelope.event().frame();
        var skip=new DetectionResult(f.scenarioId(),f.runId(),f.eventTimeUs(),f.emittedAtUs(),
                java.util.List.of(),0,"live_frame_skipped","live-admission");
        return Tuple3.of(row.f0,row.f1,FastLaneEnvelope.encode(KafkaSupport.JSON,envelope.withDetection(skip)));
    }

    public boolean catchingUp(long ageMs) {
        return intervalUs > 0 && ageMs >= catchupMs && !expired(ageMs);
    }

    public boolean due(long lastUs, long nowUs) {
        return intervalUs > 0 && nowUs > lastUs && nowUs - lastUs >= intervalUs;
    }

    /** A timely row can also age in the channel after passing the coordinator. */
    public boolean protect(boolean marked, boolean draining, long ageMs, long lastUs, long nowUs) {
        if (intervalUs == 0 || expired(ageMs)) return false;
        return marked || ((draining || catchingUp(ageMs)) && due(lastUs, nowUs));
    }
}
