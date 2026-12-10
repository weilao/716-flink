package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.DetectionBox;
import cn.ship716.nav.contract.FusionConfig;
import cn.ship716.nav.contract.TrackState;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;

public final class EvidenceRingBuffer {
    public static final long NODE_LIMIT_BYTES = 16L * 1024 * 1024;
    private static final EvidenceRingBuffer NODE_CACHE = new EvidenceRingBuffer(NODE_LIMIT_BYTES);

    public record ClipKey(String scenarioId, String runId, String clipId) implements Serializable {}
    public record Evidence(TrackState track, RadarBoxClusterer.Cluster cluster, String frameRef,
                           int frameIndex, DetectionBox bbox, String radarStatus, boolean activeRedAlert) implements Serializable {
        public Evidence(TrackState track, RadarBoxClusterer.Cluster cluster, String frameRef, int frameIndex,
                        DetectionBox bbox, String radarStatus) {
            this(track, cluster, frameRef, frameIndex, bbox, radarStatus, false);
        }
        public Evidence(TrackState track, RadarBoxClusterer.Cluster cluster, String frameRef, int frameIndex, DetectionBox bbox) {
            this(track, cluster, frameRef, frameIndex, bbox, cluster == null ? "no_cluster" : "valid");
        }
    }
    private record TargetKey(ClipKey clip, String targetId) {}
    private record Entry(TargetKey key, Evidence evidence, long bytes, long expiresAtUs) {}

    private final long limitBytes;
    private final Map<Long, Entry> entries = new LinkedHashMap<>();
    private final Map<ClipKey, LinkedHashSet<Long>> byClip = new HashMap<>();
    private final Map<TargetKey, LinkedHashSet<Long>> byTarget = new HashMap<>();
    private long sequence, estimatedBytes;

    public EvidenceRingBuffer(long limitBytes) {
        if (limitBytes <= 0) throw new IllegalArgumentException("Evidence limit must be positive");
        this.limitBytes = limitBytes;
    }

    public static EvidenceRingBuffer nodeCache() { return NODE_CACHE; }

    public synchronized void append(ClipKey clip, Evidence evidence, FusionConfig config) {
        TargetKey target = new TargetKey(clip, evidence.track().targetId());
        long bytes = 768L + 2L * (length(evidence.frameRef()) + length(target.targetId()) + length(clip.clipId())
                + length(clip.runId()) + length(clip.scenarioId()) + length(evidence.track().canonicalTrackId())
                + (evidence.bbox() == null ? 0 : length(evidence.bbox().className())));
        long expiry = Math.addExact(evidence.track().eventTimeUs(), config.historyHorizonUs);
        long id = ++sequence;
        entries.put(id, new Entry(target, evidence, bytes, expiry));
        byClip.computeIfAbsent(clip, ignored -> new LinkedHashSet<>()).add(id);
        byTarget.computeIfAbsent(target, ignored -> new LinkedHashSet<>()).add(id);
        estimatedBytes += bytes;
        trim(byTarget.get(target), config.historyPerTarget);
        trim(byClip.get(clip), config.historyPerClip);
        while (estimatedBytes > limitBytes) remove(entries.keySet().iterator().next());
    }

    public synchronized List<Evidence> read(ClipKey clip, String targetId, long asOfUs) {
        var ids = targetId == null ? byClip.get(clip) : byTarget.get(new TargetKey(clip, targetId));
        if (ids == null) return List.of();
        List<Evidence> result = new ArrayList<>();
        for (long id : ids) {
            Entry entry = entries.get(id);
            if (entry.evidence.track().eventTimeUs() <= asOfUs && asOfUs <= entry.expiresAtUs) result.add(entry.evidence);
        }
        return List.copyOf(result);
    }

    synchronized List<Evidence> snapshot(ClipKey clip) {
        var ids = byClip.get(clip);
        return ids == null ? List.of() : ids.stream().map(id -> entries.get(id).evidence()).toList();
    }

    public synchronized void prune(ClipKey clip, long nowUs) {
        // Keys can replay different historical dates concurrently. Age only the advancing clip here;
        // stale clips remain bounded by the node cap, and reads enforce the requested event-time horizon.
        var ids = byClip.get(clip);
        if (ids == null) return;
        for (long id : List.copyOf(ids)) {
            if (entries.get(id).expiresAtUs < nowUs) remove(id);
        }
    }

    public synchronized void clear(ClipKey clip) {
        var ids = byClip.get(clip);
        if (ids != null) for (long id : List.copyOf(ids)) remove(id);
    }

    public synchronized long estimatedBytes() { return estimatedBytes; }

    private void trim(LinkedHashSet<Long> ids, int maxSize) {
        if (ids != null) while (ids.size() > maxSize) remove(ids.iterator().next());
    }

    private void remove(long id) {
        Entry entry = entries.remove(id);
        estimatedBytes -= entry.bytes;
        unindex(byTarget, entry.key, id);
        unindex(byClip, entry.key.clip, id);
    }

    private static <K> void unindex(Map<K, LinkedHashSet<Long>> index, K key, long value) {
        var ids = index.get(key);
        ids.remove(value);
        if (ids.isEmpty()) index.remove(key);
    }

    private static int length(String text) { return text == null ? 0 : text.length(); }
}
