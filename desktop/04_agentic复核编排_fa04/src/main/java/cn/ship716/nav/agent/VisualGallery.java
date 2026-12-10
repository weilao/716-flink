package cn.ship716.nav.agent;

import cn.ship716.nav.contract.DetectionBox;
import cn.ship716.nav.contract.FusionConfig;
import java.io.Serializable;
import java.util.*;

/** Persist this run-scoped state with the entity revisions that modify it. */
public final class VisualGallery implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final double MIN_CROP_AREA = 9;
    private static final double MIN_FEATURE_QUALITY = 0.15;
    private static final long DIVERSE_TIME_US = 500_000;
    private static final double DIVERSE_VIEW_DEG = 15;

    public record Frame(String trackletId, String clipId, String frameRef, long eventTimeUs, DetectionBox bbox,
                        double sharpness, double quality, boolean unoccluded, double validCropAreaPx,
                        Double viewAngleDeg) implements Serializable {
        boolean usable() {
            return trackletId != null && !trackletId.isBlank() && frameRef != null && !frameRef.isBlank()
                    && bbox != null && Double.isFinite(bbox.x1()) && Double.isFinite(bbox.y1())
                    && Double.isFinite(bbox.x2()) && Double.isFinite(bbox.y2())
                    && bbox.x2() > bbox.x1() && bbox.y2() > bbox.y1() && unoccluded
                    && Double.isFinite(validCropAreaPx) && validCropAreaPx >= MIN_CROP_AREA
                    && Double.isFinite(sharpness) && sharpness > 0
                    && Double.isFinite(quality) && quality >= MIN_FEATURE_QUALITY && quality <= 1;
        }
    }
    public record Shortlist(String scenarioId, String runId, String canonicalEntityId, long entityVersion,
                            List<Frame> frames, double viewDispersionDeg) implements Serializable {
        public long galleryVersion() { return entityVersion; }
        public boolean hasUsableVisualEvidence() { return !frames.isEmpty(); }
    }
    private record CropKey(String clipId, String frameRef, DetectionBox bbox, String trackletId) {}
    private record Entity(long version, List<Frame> frames, boolean mergedAway) implements Serializable {}

    private final String scenarioId;
    private final String runId;
    private final int capacity;
    private final Map<String, Entity> entries = new HashMap<>();

    public VisualGallery(String scenarioId, String runId, FusionConfig config) {
        this.scenarioId = Objects.requireNonNull(scenarioId);
        this.runId = Objects.requireNonNull(runId);
        capacity = Math.max(0, config.imageGalleryMaxEntries);
    }

    public synchronized void record(String scenarioId, String runId, String canonicalEntityId,
                                    long entityVersion, Frame frame) {
        requireScope(scenarioId, runId);
        Objects.requireNonNull(frame);
        var prior = entity(canonicalEntityId);
        if (prior.mergedAway() || entityVersion < prior.version()) return;
        var pool = new ArrayList<>(prior.frames());
        if (frame.usable()) pool.add(frame);
        entries.put(canonicalEntityId, new Entity(entityVersion, select(pool, capacity), false));
    }

    public synchronized Shortlist shortlist(String scenarioId, String runId, String canonicalEntityId, int topK) {
        return shortlist(scenarioId, runId, canonicalEntityId, topK, Long.MIN_VALUE, Long.MAX_VALUE);
    }

    public synchronized Shortlist shortlist(String scenarioId, String runId, String canonicalEntityId,
                                            int topK, long startUs, long endUs) {
        requireScope(scenarioId, runId);
        var entity = entity(canonicalEntityId);
        var selected = select(entity.frames().stream().filter(f -> f.eventTimeUs() >= startUs && f.eventTimeUs() <= endUs)
                .toList(), Math.max(0, Math.min(topK, capacity)));
        double dispersion = 0;
        for (int i = 0; i < selected.size(); i++) {
            for (int j = i + 1; j < selected.size(); j++) {
                dispersion = Math.max(dispersion, angleDistance(selected.get(i), selected.get(j)));
            }
        }
        return new Shortlist(scenarioId, runId, canonicalEntityId, entity.version(), selected, dispersion);
    }

    public synchronized void merge(String survivorEntityId, String sourceEntityId, long newVersion) {
        if (Objects.equals(survivorEntityId, sourceEntityId)) throw new IllegalArgumentException("same_gallery_entity");
        var survivor = entity(survivorEntityId);
        var source = entity(sourceEntityId);
        if (source.mergedAway() && survivor.version() == newVersion && source.version() == newVersion) return;
        if (survivor.mergedAway() || source.mergedAway()) throw new IllegalArgumentException("inactive_gallery_entity");
        requireNewVersion(newVersion, survivor, source);
        var pool = new ArrayList<>(survivor.frames());
        pool.addAll(source.frames());
        entries.put(survivorEntityId, new Entity(newVersion, select(pool, capacity), false));
        entries.put(sourceEntityId, new Entity(newVersion, List.of(), true));
    }

    public synchronized void split(String originalEntityId, String newBranchEntityId, Set<String> movedTrackletIds,
                                   long originalVersion, long branchVersion) {
        if (Objects.equals(originalEntityId, newBranchEntityId)) throw new IllegalArgumentException("same_gallery_entity");
        var original = entity(originalEntityId);
        var branch = entity(newBranchEntityId);
        if (original.mergedAway() || !branch.mergedAway() && branch.version() >= 0) {
            throw new IllegalArgumentException("invalid_gallery_branch");
        }
        requireNewVersion(originalVersion, original);
        requireNewVersion(branchVersion, branch);
        var moved = Set.copyOf(movedTrackletIds);
        var left = original.frames().stream().filter(f -> !moved.contains(f.trackletId())).toList();
        var right = original.frames().stream().filter(f -> moved.contains(f.trackletId())).toList();
        entries.put(originalEntityId, new Entity(originalVersion, left, false));
        entries.put(newBranchEntityId, new Entity(branchVersion, right, false));
    }

    public synchronized void split(String originalEntityId, String newBranchEntityId, Set<String> movedTrackletIds,
                                   long newVersion) {
        split(originalEntityId, newBranchEntityId, movedTrackletIds, newVersion, newVersion);
    }

    public void requireScope(String scenario, String run) {
        if (!scenarioId.equals(scenario) || !runId.equals(run)) throw new IllegalArgumentException("gallery_scope_mismatch");
    }

    private Entity entity(String id) {
        if (id == null || id.isBlank()) throw new IllegalArgumentException("missing_canonical_entity");
        return entries.getOrDefault(id, new Entity(-1, List.of(), false));
    }

    private static void requireNewVersion(long version, Entity... entities) {
        for (var entity : entities) {
            if (version <= entity.version()) throw new IllegalArgumentException("stale_gallery_version");
        }
    }

    private static List<Frame> select(List<Frame> pool, int limit) {
        var ranked = pool.stream().filter(Frame::usable).sorted(Comparator.comparingDouble(Frame::quality).reversed()
                .thenComparing(Comparator.comparingDouble(Frame::sharpness).reversed())
                .thenComparing(Comparator.comparingLong(Frame::eventTimeUs).reversed())
                .thenComparing(Frame::trackletId).thenComparing(Frame::frameRef)).toList();
        var selected = new ArrayList<Frame>();
        var seen = new HashSet<CropKey>();
        for (var frame : ranked) {
            if (selected.size() >= limit) break;
            var box = frame.bbox();
            var crop = new DetectionBox(box.x1(), box.y1(), box.x2(), box.y2(), 0, 0, null);
            if (seen.add(new CropKey(frame.clipId(), frame.frameRef(), crop, frame.trackletId())) && selected.stream()
                    .noneMatch(other -> other.trackletId().equals(frame.trackletId())
                            && Math.abs((double) frame.eventTimeUs() - other.eventTimeUs()) < DIVERSE_TIME_US
                            && angleDistance(frame, other) < DIVERSE_VIEW_DEG)) selected.add(frame);
        }
        return List.copyOf(selected);
    }

    private static double angleDistance(Frame a, Frame b) {
        if (a.viewAngleDeg() == null || b.viewAngleDeg() == null
                || !Double.isFinite(a.viewAngleDeg()) || !Double.isFinite(b.viewAngleDeg())) return 0;
        return Math.abs(Math.IEEEremainder(a.viewAngleDeg() - b.viewAngleDeg(), 360));
    }
}
