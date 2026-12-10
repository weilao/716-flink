package cn.ship716.nav.agent;

import cn.ship716.nav.contract.AnomalyEvent;
import cn.ship716.nav.contract.FusionConfig;
import cn.ship716.nav.contract.RadarPoint;
import cn.ship716.nav.contract.RadarSweepEvent;
import cn.ship716.nav.fusion.ReviewInput;
import java.io.Serializable;
import java.util.*;

/** Run-scoped raw data. Track and entity IDs describe the query, never a raw point assignment. */
public final class RawRadarHistory implements Serializable {
    private static final long serialVersionUID = 1L;

    public enum Status { RETURN_PRESENT, NO_RETURN, MISSING, LATE }

    public record PointRef(String clipId, long sweepTimeUs, int pointIndex) implements Serializable {}
    public record CandidatePoint(PointRef ref, long eventTimeUs, double rangeM, double bearingDeg,
                                 double radialVelocityMps, double quality, RadarPoint point) implements Serializable {}
    public record SweepEvidence(long eventTimeUs, String clipId, Status status, RadarSweepEvent rawSweep,
                                List<CandidatePoint> unassociatedCandidates, boolean truncated) implements Serializable {}
    public record Query(String scenarioId, String runId, String targetId, String canonicalEntityId,
                        long startUs, long endUs, List<SweepEvidence> sweeps,
                        List<AnomalyEvent.UnassociatedRadarSummary> candidateSummaries) implements Serializable {}

    private record Key(long timeUs, String clipId) implements Serializable, Comparable<Key> {
        @Override public int compareTo(Key other) {
            int byTime = Long.compare(timeUs, other.timeUs);
            return byTime == 0 ? Comparator.nullsFirst(String::compareTo).compare(clipId, other.clipId) : byTime;
        }
    }
    private record Entry(ReviewInput.RawRadarSample raw, Status status) implements Serializable {}
    private record Summary(String targetId, String entityId, AnomalyEvent.UnassociatedRadarSummary data)
            implements Serializable {}

    private final String scenarioId;
    private final String runId;
    private final long horizonUs;
    private final int capacity;
    private final int pointsPerSweep;
    private final double minimumPower;
    private final double maximumRange;
    private final TreeMap<Key, Entry> sweeps = new TreeMap<>();
    private final TreeMap<Long, Map<String, Summary>> summaries = new TreeMap<>();
    private long watermark = Long.MIN_VALUE;

    public RawRadarHistory(String scenarioId, String runId, FusionConfig config) {
        this.scenarioId = Objects.requireNonNull(scenarioId);
        this.runId = Objects.requireNonNull(runId);
        horizonUs = config.rawRadarHistoryUs;
        capacity = Math.max(1, config.historyPerClip);
        pointsPerSweep = (int) Math.min(Integer.MAX_VALUE, capacity * 16L);
        minimumPower = config.minimumRadarPower;
        maximumRange = config.maximumRadarRangeM;
    }

    public synchronized void record(ReviewInput.RawRadarSample sample) {
        var sweep = sample.sweep();
        requireScope(sweep.scenarioId(), sweep.runId());
        if (sweep.points().size() > pointsPerSweep) {
            sweep = new RadarSweepEvent(sweep.scenarioId(), sweep.runId(), sweep.clipId(), sweep.eventTimeUs(),
                    sweep.emittedAtUs(), sweep.points().subList(0, pointsPerSweep));
            var indices = sample.associatedIndices().stream().filter(i -> i >= 0 && i < pointsPerSweep).toList();
            sample = new ReviewInput.RawRadarSample(sweep, Set.copyOf(indices), true, sample.late());
        }
        Status status = sample.late() ? Status.LATE : sweep.points().isEmpty() && !sample.truncated()
                ? Status.NO_RETURN : Status.RETURN_PRESENT;
        var key = new Key(sweep.eventTimeUs(), sweep.clipId());
        var previous = sweeps.get(key);
        if (previous != null && previous.raw() != null) {
            var known = previous.raw();
            if (!known.late() && sample.late()) return;
            if (known.sweep().equals(sweep)) {
                var associated = new HashSet<>(known.associatedIndices());
                associated.addAll(sample.associatedIndices());
                sample = new ReviewInput.RawRadarSample(sweep, associated, sample.truncated(), sample.late());
            }
        }
        sweeps.put(key, new Entry(sample, status));
        prune(sweep.eventTimeUs());
    }

    public synchronized void record(ReviewInput input) {
        var event = input.anomaly();
        requireScope(event.scenarioId(), event.runId());
        input.rawRadar().forEach(this::record);
        var sweep = event.radarSweep();
        if (event.type() == AnomalyEvent.Type.LATE_RADAR && sweep != null
                && !sweeps.containsKey(new Key(sweep.eventTimeUs(), sweep.clipId()))) {
            record(new ReviewInput.RawRadarSample(sweep, Set.of(), false, true));
        }
        var evidence = event.evidenceSummary();
        if (evidence != null && "MISSING".equals(evidence.radarStatus())
                || "no_radar_sweep".equals(event.detail())) {
            recordMissing(scenarioId, runId, event.clipId(), event.eventTimeUs());
        }
        if (event.unassociatedRadarSummary() != null) {
            var byWindow = summaries.computeIfAbsent(event.eventTimeUs(), time -> new LinkedHashMap<>());
            String key = event.windowId() != null ? event.windowId() : event.targetId();
            byWindow.put(key, new Summary(event.targetId(), event.canonicalEntityId(), event.unassociatedRadarSummary()));
            while (byWindow.size() > capacity) byWindow.remove(byWindow.keySet().iterator().next());
        }
        prune(event.eventTimeUs());
    }

    public synchronized void recordMissing(String scenarioId, String runId, String clipId, long expectedTimeUs) {
        requireScope(scenarioId, runId);
        sweeps.putIfAbsent(new Key(expectedTimeUs, clipId), new Entry(null, Status.MISSING));
        prune(expectedTimeUs);
    }

    public synchronized Query query(String scenarioId, String runId, String targetId, String entityId,
                                    long startUs, long endUs) {
        requireScope(scenarioId, runId);
        if (endUs < startUs) throw new IllegalArgumentException("inverted_radar_window");
        var rows = sweeps.entrySet().stream().filter(e -> e.getKey().timeUs() >= startUs && e.getKey().timeUs() <= endUs)
                .map(e -> evidence(e.getKey(), e.getValue())).toList();
        var candidates = summaries.headMap(endUs, true).values().stream().flatMap(m -> m.values().stream())
                .filter(s -> (targetId == null && entityId == null || targetId != null && targetId.equals(s.targetId())
                        || entityId != null && entityId.equals(s.entityId()) || s.targetId() == null && s.entityId() == null)
                        && s.data().intervalEndUs() != null && s.data().intervalEndUs() >= startUs
                        && s.data().intervalStartUs() != null && s.data().intervalStartUs() <= endUs)
                .map(Summary::data).distinct().toList();
        return new Query(scenarioId, runId, targetId, entityId, startUs, endUs, rows, candidates);
    }

    private SweepEvidence evidence(Key key, Entry entry) {
        if (entry.raw() == null) return new SweepEvidence(key.timeUs(), key.clipId(), entry.status(), null, List.of(), false);
        var raw = entry.raw();
        var candidates = new ArrayList<CandidatePoint>();
        for (int i = 0; i < raw.sweep().points().size(); i++) {
            if (raw.associatedIndices().contains(i)) continue;
            var point = raw.sweep().points().get(i);
            double velocity = Double.isFinite(point.compVelocityMps()) ? point.compVelocityMps() : point.dopplerMps();
            if (!(point.rangeM() > 0 && point.rangeM() <= maximumRange && Double.isFinite(point.azimuthDeg())
                    && Double.isFinite(velocity) && Double.isFinite(point.powerDb()) && point.powerDb() >= minimumPower)) continue;
            candidates.add(new CandidatePoint(new PointRef(key.clipId(), key.timeUs(), i), point.eventTimeUs(),
                    point.rangeM(), point.azimuthDeg(), velocity, point.powerDb(), point));
        }
        return new SweepEvidence(key.timeUs(), key.clipId(), entry.status(), raw.sweep(), List.copyOf(candidates), raw.truncated());
    }

    private void requireScope(String scenario, String run) {
        if (!scenarioId.equals(scenario) || !runId.equals(run)) throw new IllegalArgumentException("radar_scope_mismatch");
    }

    private void prune(long timeUs) {
        watermark = Math.max(watermark, timeUs);
        long cutoff = watermark < Long.MIN_VALUE + horizonUs ? Long.MIN_VALUE : watermark - horizonUs;
        while (!sweeps.isEmpty() && (sweeps.firstKey().timeUs() < cutoff || sweeps.size() > capacity)) sweeps.pollFirstEntry();
        while (!summaries.isEmpty() && (summaries.firstKey() < cutoff || summaries.size() > capacity)) summaries.pollFirstEntry();
    }
}
