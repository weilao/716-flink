package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.AnomalyEvent;
import cn.ship716.nav.contract.DetectionBox;
import cn.ship716.nav.contract.TrackState;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import java.io.Serializable;
import java.security.MessageDigest;
import java.util.*;

/** A causal, immutable snapshot. Pixel-derived evidence is attached by the asynchronous reviewer. */
public record EvidenceBundle(String scenarioId, String runId, String clipId, String targetId,
                             String windowId, long windowStartUs, long observedAtUs, long validUntilUs,
                             AnomalyEvent.Type type, Hypothesis hypothesis, String conflictComponent,
                             boolean crossModalConflict, Map<String, Long> trackVersions,
                             Map<String, Long> entityVersions, List<Physics> physics,
                             List<CropRef> crops, List<RadarBinding> radar,
                             Map<String, AdvisoryMember> advisoryTopology) implements Serializable {
    private static final JsonMapper CANONICAL = JsonMapper.builder()
            .enable(MapperFeature.SORT_PROPERTIES_ALPHABETICALLY)
            .enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS).build();
    public record Hypothesis(String id, long generation, long candidateGraphEpoch, boolean competing,
                             List<String> candidates, long validUntilUs) implements Serializable {
        public Hypothesis { candidates = List.copyOf(candidates); }
    }
    public record Physics(String candidate, boolean compatible, String counterEvidence,
                          Double positionResidualPx, Double logAreaRatio, Double radialVelocityResidualMps,
                          Long gapUs, Double egoDxPx, Double egoDyPx) implements Serializable {
        public Physics(String candidate, boolean compatible, String counterEvidence,
                       Double positionResidualPx, Double logAreaRatio, Double radialVelocityResidualMps,
                       Long gapUs) {
            this(candidate, compatible, counterEvidence, positionResidualPx, logAreaRatio,
                    radialVelocityResidualMps, gapUs, 0.0, 0.0);
        }
    }
    public record CropRef(String id, String targetId, String clipId, long eventTimeUs, String frameRef,
                          DetectionBox box) implements Serializable {}
    public record RadarBinding(String trackId, String sweepId, Long sweepTimeUs, String association,
                               Double rangeM, Double radialVelocityMps, Integer pointCount,
                               Double projectedU, Double projectedV, List<Integer> pointIndices) implements Serializable {
        public RadarBinding { pointIndices = List.copyOf(pointIndices); }
    }

    public record AdvisoryMember(boolean active, String canonicalId, Long entityVersion, long identityRevision,
                                 String hypothesisId, long generation, long graphEpoch) implements Serializable {}

    public EvidenceBundle {
        advisoryTopology = advisoryTopology == null ? Map.of() : Map.copyOf(advisoryTopology);
        trackVersions = Map.copyOf(trackVersions);
        entityVersions = Map.copyOf(entityVersions);
        physics = List.copyOf(physics);
        crops = List.copyOf(crops);
        radar = List.copyOf(radar);
    }

    public String digest() {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(CANONICAL.writeValueAsBytes(this)));
        } catch (Exception e) {
            throw new IllegalStateException("Cannot fingerprint evidence", e);
        }
    }

    public static EvidenceBundle capture(ReviewInput input, long observedAtUs, Hypothesis h,
                                         String component, List<Physics> physics, Map<String, Long> trackVersions,
                                         Map<String, AdvisoryMember> advisoryTopology) {
        return capture(input, observedAtUs, h, component, physics, trackVersions, advisoryTopology, 1920, 1080);
    }

    static double cropGeometry(DetectionBox box, int width, int height) {
        double w = box.x2() - box.x1(), h = box.y2() - box.y1();
        if (Math.min(w, h) < 8 || w * h < 144) return 0;
        boolean xEdge = box.x1() <= 2 || box.x2() >= width - 2;
        boolean yEdge = box.y1() <= 2 || box.y2() >= height - 2;
        if (xEdge && yEdge || (xEdge || yEdge) && ((xEdge ? w : h) < 42 || Math.min(w, h) < 18 || w * h < 1200))
            return 0;
        return box.confidence() * Math.min(1, Math.sqrt(w * h / 4096)) * (xEdge || yEdge ? .75 : 1);
    }

    static EvidenceBundle capture(ReviewInput input, long observedAtUs, Hypothesis h,
                                  String component, List<Physics> physics, Map<String, Long> trackVersions,
                                  Map<String, AdvisoryMember> advisoryTopology, int width, int height) {
        var a = input.anomaly();
        long deadline = h == null ? input.expiresAtUs() : Math.min(input.expiresAtUs(), h.validUntilUs());
        var groups = new TreeMap<String, List<EvidenceRingBuffer.Evidence>>();
        var representatives = new HashMap<String, String>();
        if (h != null) for (String id : h.candidates()) {
            var topology = advisoryTopology.get(id);
            if (topology != null && topology.canonicalId() != null) representatives.put(topology.canonicalId(), id);
        }
        for (var e : input.history()) {
            TrackState t = e.track();
            if (t.eventTimeUs() > observedAtUs || !Objects.equals(t.clipId(), a.clipId())
                    || !Objects.equals(t.scenarioId(), a.scenarioId()) || !Objects.equals(t.runId(), a.runId())) continue;
            String owner = t.targetId();
            var topology = advisoryTopology.get(t.targetId());
            String canonical = topology == null ? t.canonicalEntityId() : topology.canonicalId();
            if (!Objects.equals(a.targetId(), owner) && !input.candidateVersions().containsKey(owner)
                    && (h == null || !h.candidates().contains(owner))) {
                owner = representatives.get(canonical);
                if (owner == null) continue;
            }
            groups.computeIfAbsent(owner, key -> new ArrayList<>()).add(e);
        }
        var crops = new ArrayList<CropRef>();
        var radar = new ArrayList<RadarBinding>();
        for (var entry : groups.entrySet().stream().limit(7).toList()) {
            var group = entry.getValue();
            group.sort(Comparator.comparingLong((EvidenceRingBuffer.Evidence e) -> e.track().eventTimeUs())
                    .thenComparingInt(EvidenceRingBuffer.Evidence::frameIndex).reversed());
            var measured = group.stream().filter(e -> e.track().missedFrames() == 0
                    && Objects.equals(e.track().lastVisionUs(), e.track().eventTimeUs())
                    && e.bbox() != null && e.frameRef() != null).toList();
            var chosen = new ArrayList<EvidenceRingBuffer.Evidence>();
            var ranked = measured.stream().sorted(Comparator.comparingDouble((EvidenceRingBuffer.Evidence e) ->
                    cropGeometry(e.bbox(), width, height)).reversed()).toList();
            for (var e : ranked) {
                if (chosen.size() == 5) break;
                if (chosen.stream().noneMatch(prior ->
                        Math.abs(prior.track().eventTimeUs() - e.track().eventTimeUs()) < 70_000)) chosen.add(e);
            }
            long spacing = entry.getKey().equals(a.targetId()) ? 40_000 : 375_000;
            for (var e : ranked) {
                if (chosen.size() == 13 || cropGeometry(e.bbox(), width, height) <= 0) break;
                if (chosen.stream().noneMatch(prior ->
                        Math.abs(prior.track().eventTimeUs() - e.track().eventTimeUs()) < spacing)) chosen.add(e);
            }
            for (var e : chosen) {
                var t = e.track();
                crops.add(new CropRef(t.targetId() + "/frame/" + e.frameIndex() + "/" + t.eventTimeUs(),
                        entry.getKey(), t.clipId(), t.eventTimeUs(), e.frameRef(), e.bbox()));
            }
            var seenSweeps = new HashSet<Long>();
            for (var e : group) {
                TrackState t = e.track();
                Long sweep = t.radarSweepTimeUs();
                if (sweep != null && sweep <= observedAtUs && seenSweeps.size() < 3 && seenSweeps.add(sweep)) {
                    var cluster = e.cluster();
                    radar.add(new RadarBinding(t.targetId(), a.clipId() + "/sweep/" + sweep, sweep, e.radarStatus(),
                            t.rangeM(), t.radialVelocityMps(), cluster == null ? null : cluster.pointCount(),
                            cluster == null ? null : cluster.u(), cluster == null ? null : cluster.v(), cluster == null ? List.of() : cluster.pointIndices().stream().limit(32).toList()));
                }
            }
        }
        var summary = a.unassociatedRadarSummary();
        if (summary != null && summary.sweepTimeUs() != null && summary.sweepTimeUs() <= observedAtUs) {
            radar.add(new RadarBinding(a.targetId(), a.clipId() + "/sweep/" + summary.sweepTimeUs(),
                    summary.sweepTimeUs(), "unassociated", summary.rangeMinM(), summary.radialVelocityMinMps(),
                    summary.candidateIndices().size(), null, null, summary.candidateIndices().stream().limit(32).toList()));
        }
        boolean conflict = "PRESENT_CONFLICT".equals(a.evidenceSummary() == null ? null : a.evidenceSummary().radarStatus())
                || groups.values().stream().filter(g -> !g.isEmpty())
                .map(g -> g.get(0).track()).anyMatch(t -> t.modalityState() == cn.ship716.nav.contract.ModalityState.CROSS_MODAL_CONFLICT
                        && observedAtUs - t.eventTimeUs() <= 250_000);
        return new EvidenceBundle(a.scenarioId(), a.runId(), a.clipId(), a.targetId(), a.windowId(),
                a.windowStartUs() == null ? a.eventTimeUs() : a.windowStartUs(), observedAtUs, deadline, a.type(),
                h, component, conflict, trackVersions, input.expectedEntityVersions(), physics, crops, radar, advisoryTopology);
    }
}
