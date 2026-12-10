package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.FusionConfig;
import cn.ship716.nav.contract.RadarSweepEvent;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;

/** Associates a late measurement with historical evidence at its original event time. */
public final class LateRadarAssociation {
    public record Match(EvidenceRingBuffer.Evidence evidence, RadarBoxClusterer.Cluster cluster, double residualPx) {}

    private LateRadarAssociation() {}

    public static Match uniqueCloseMatch(RadarSweepEvent sweep, List<EvidenceRingBuffer.Evidence> history,
                                         FusionConfig config) {
        if (sweep == null || sweep.emittedAtUs() <= sweep.eventTimeUs()
                || sweep.emittedAtUs() - sweep.eventTimeUs() > Math.min(config.lateRadarUs, 5_000_000)) return null;
        var clusterer = new RadarBoxClusterer(config);
        var byTarget = new LinkedHashMap<String, EvidenceRingBuffer.Evidence>();
        history.stream().filter(e -> e.track().missedFrames() == 0 && e.bbox() != null
                        && Math.abs(e.track().eventTimeUs() - sweep.eventTimeUs()) <= config.pairingWindowUs)
                .sorted(Comparator.comparingLong(e -> Math.abs(e.track().eventTimeUs() - sweep.eventTimeUs())))
                .forEach(e -> byTarget.putIfAbsent(e.track().targetId(), e));
        var independent = config.usesJointRadarAssociation() ? clusterer.clusterSweep(sweep) : List.<RadarBoxClusterer.Cluster>of();
        Match match = null;
        for (var evidence : byTarget.values()) {
            var box = evidence.bbox();
            var legacy = config.usesJointRadarAssociation() ? null : clusterer.cluster(box, sweep);
            var candidates = config.usesJointRadarAssociation() ? independent
                    : legacy == null ? List.<RadarBoxClusterer.Cluster>of() : List.of(legacy);
            var track = evidence.track();
            double dt = (sweep.eventTimeUs() - track.eventTimeUs()) / 1_000_000.0;
            double u = (box.x1() + box.x2()) / 2 + track.velocityX() * dt;
            double v = (box.y1() + box.y2()) / 2 + track.velocityY() * dt;
            for (var cluster : candidates) {
                if (!cluster.valid(config) || cluster.u() == null || cluster.v() == null) continue;
                if (config.usesJointRadarAssociation() && (cluster.u() < box.x1() || cluster.u() > box.x2()
                        || cluster.v() < box.y1() || cluster.v() > box.y2())) continue;
                double residual = Math.hypot(cluster.u() - u, cluster.v() - v);
                if (!(residual <= config.relinkMaxProjectionResidualPx)) continue;
                if (track.rangeM() != null) {
                    var velocity = track.radialVelocityMps();
                    double reference = velocity == null ? track.rangeM() : track.rangeM() + velocity * dt;
                    if (Math.abs(cluster.rangeM() - reference) > 4.0) continue;
                }
                if (match != null) return null;
                match = new Match(evidence, cluster, residual);
            }
        }
        return match != null && match.cluster().rangeM() < Math.min(20, config.redAlertRangeM) ? match : null;
    }
}
