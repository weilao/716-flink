package cn.ship716.nav.agent;

import cn.ship716.nav.contract.FusionConfig;
import cn.ship716.nav.fusion.EvidenceRingBuffer;
import cn.ship716.nav.fusion.EvidenceRingBuffer.Evidence;
import cn.ship716.nav.fusion.RadarBoxClusterer.Cluster;
import cn.ship716.nav.fusion.ReviewInput;
import java.util.*;

/** Read event-time evidence, preferring the immutable snapshot carried by the request. */
public final class TrajectoryRadarTool {
    public record History(List<Evidence> points, Evidence lastObserved, List<Cluster> radar) {}

    public record EvidenceRef(String clipId, String targetId, String canonicalEntityId, long eventTimeUs,
                              Long sweepTimeUs, String frameRef, List<RawRadarHistory.PointRef> radarPoints) {}
    public record AssociatedRadar(long sweepTimeUs, double rangeM, Double bearingDeg, Double radialVelocityMps,
                                  Double quality, int pointCount, EvidenceRef reference) {}
    public record WindowHistory(String windowId, long startUs, long endUs, List<Evidence> track,
                                List<AssociatedRadar> associatedRadar, RawRadarHistory.Query rawRadar,
                                List<EvidenceRef> evidenceRefs, double toolLatencyMs) {}

    public WindowHistory inspect(ReviewInput input, FusionConfig config) {
        var event = input.anomaly();
        return inspect(input, new RawRadarHistory(event.scenarioId(), event.runId(), config), config);
    }

    public WindowHistory inspect(ReviewInput input, RawRadarHistory rawHistory, FusionConfig config) {
        long started = System.nanoTime();
        var event = input.anomaly();
        long end = event.windowEndUs() == null ? event.eventTimeUs() : event.windowEndUs();
        long start = event.windowStartUs() == null ? end - config.anomalyWindowUs : event.windowStartUs();
        var track = snapshot(input, end).stream().filter(e -> e.track().eventTimeUs() >= start)
                .filter(e -> event.scenarioId().equals(e.track().scenarioId()) && event.runId().equals(e.track().runId()))
                .filter(e -> event.targetId() == null && event.canonicalEntityId() == null
                        || event.targetId() != null && event.targetId().equals(e.track().targetId())
                        || event.canonicalEntityId() != null && event.canonicalEntityId().equals(e.track().canonicalEntityId()))
                .toList();
        rawHistory.record(input);
        var associated = new LinkedHashMap<List<Object>, AssociatedRadar>();
        var refs = new ArrayList<EvidenceRef>();
        for (var row : track) {
            var cluster = "valid".equals(row.radarStatus()) ? row.cluster() : null;
            var state = row.track();
            String clip = state.clipId() == null ? event.clipId() : state.clipId();
            var pointRefs = cluster == null ? List.<RawRadarHistory.PointRef>of() : cluster.pointIndices().stream()
                    .map(i -> new RawRadarHistory.PointRef(clip, cluster.radarSweepTimeUs(), i)).toList();
            var ref = new EvidenceRef(clip, state.targetId(), state.canonicalEntityId(), state.eventTimeUs(),
                    state.radarSweepTimeUs(), row.frameRef(), pointRefs);
            refs.add(ref);
            if ("no_radar_sweep".equals(row.radarStatus())) {
                rawHistory.recordMissing(event.scenarioId(), event.runId(), clip, state.eventTimeUs());
            }
            if (cluster != null) {
                var velocity = cluster.compVelocityMps() == null ? cluster.dopplerMps() : cluster.compVelocityMps();
                associated.putIfAbsent(Arrays.asList(clip, state.targetId(), cluster.radarSweepTimeUs()),
                        new AssociatedRadar(cluster.radarSweepTimeUs(), cluster.rangeM(), cluster.bearingDeg(),
                                velocity, cluster.powerDb(), cluster.pointCount(), ref));
            }
        }
        var radar = rawHistory.query(event.scenarioId(), event.runId(), event.targetId(), event.canonicalEntityId(),
                start - config.pairingWindowUs, end + config.pairingWindowUs);
        var series = associated.values().stream().sorted(Comparator.comparingLong(AssociatedRadar::sweepTimeUs)).toList();
        return new WindowHistory(event.windowId(), start, end, track, series, radar, List.copyOf(refs),
                (System.nanoTime() - started) / 1_000_000.0);
    }

    public List<Evidence> snapshot(ReviewInput input, long asOfUs) {
        var a = input.anomaly();
        var key = new EvidenceRingBuffer.ClipKey(a.scenarioId(), a.runId(), a.clipId());
        var source = input.history() == null
                ? EvidenceRingBuffer.nodeCache().read(key, null, asOfUs) : input.history();
        return source.stream().filter(e -> e.track().eventTimeUs() <= asOfUs)
                .sorted(Comparator.comparingLong((Evidence e) -> e.track().eventTimeUs())
                        .thenComparing(e -> e.track().targetId())).toList();
    }

    public History trajectory(List<Evidence> snapshot, String targetId, long beforeUs) {
        var points = snapshot.stream().filter(e -> Objects.equals(targetId, e.track().targetId())
                && e.track().eventTimeUs() <= beforeUs).toList();
        Evidence observed = null;
        var radar = new TreeMap<Long, Cluster>();
        for (Evidence e : points) {
            if (e.track().missedFrames() == 0 && e.bbox() != null) observed = e;
            if (e.cluster() != null && "valid".equals(e.radarStatus())) {
                radar.put(e.cluster().radarSweepTimeUs(), e.cluster());
            }
        }
        return new History(points, observed, List.copyOf(radar.values()));
    }

    public static boolean activeAndMissing(History history) {
        int n = history.points().size();
        if (n < 2) return false;
        var last = history.points().get(n - 1);
        var prior = history.points().get(n - 2);
        return last.activeRedAlert() && last.frameIndex() == prior.frameIndex() + 1
                && !"valid".equals(last.radarStatus()) && !"valid".equals(prior.radarStatus());
    }
}
