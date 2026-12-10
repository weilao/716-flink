package cn.ship716.nav.agent;

import cn.ship716.nav.fusion.EvidenceRingBuffer;
import cn.ship716.nav.fusion.EvidenceRingBuffer.Evidence;
import cn.ship716.nav.fusion.RadarBoxClusterer;
import cn.ship716.nav.fusion.ReviewInput;
import org.apache.flink.agents.api.annotation.Tool;
import java.util.List;
import java.util.Map;

public final class ReviewTools {
    private ReviewTools() {}

    @Tool(description = "Read immutable event-time track and radar evidence for a review request")
    public static Evidence[] TrajectoryRadarTool(ReviewInput input) {
        var anomaly = input.anomaly();
        var key = new EvidenceRingBuffer.ClipKey(anomaly.scenarioId(), anomaly.runId(), anomaly.clipId());
        List<Evidence> source = input.history() == null
                ? EvidenceRingBuffer.nodeCache().read(key, null, anomaly.eventTimeUs()) : input.history();
        return source.stream().filter(e -> e.track().eventTimeUs() <= anomaly.eventTimeUs())
                .sorted(java.util.Comparator.comparingLong((Evidence e) -> e.track().eventTimeUs())
                        .thenComparing(e -> e.track().targetId())).toArray(Evidence[]::new);
    }

    @Tool(description = "Apply the configured adaptive vessel-width physical projection gate to a proposed track match")
    public static MotionProjectionTool.Check MotionProjectionTool(Evidence query, Evidence prior,
                                                                   cn.ship716.nav.contract.FusionConfig config) {
        return new MotionProjectionTool().check(query, prior, config);
    }

    @Tool(description = "Compare vessel keyframe crops using the configured visual service")
    public static KeyframeCropTool.Comparison KeyframeCropTool(String url, String run, Evidence query,
                                  Map<String, Evidence> candidates, long deadlineNs) throws Exception {
        return new KeyframeCropTool().compare(url, run, query, candidates, deadlineNs);
    }
}
