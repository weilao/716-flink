package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.EntityIdentity;
import cn.ship716.nav.contract.TrackletIdentity;
import cn.ship716.nav.contract.EntityIdentity.TrackPhase;
import java.io.Serializable;
import java.util.*;

/** Run-scoped identity graph. Homes and effective edges are authoritative, roots are derived. */
public final class EntityRegistry implements Serializable {
    private static final long serialVersionUID = 7356062540901952307L;
    public record Tracklet(String targetId, String homeEntityId, TrackPhase phase, long firstUs, long lastUs)
            implements Serializable {}
    public record VisualReference(String frameRef, long timeUs) implements Serializable {}
    public record MergeEdge(String revisionId, String survivor, String source) implements Serializable {}
    public record CannotLinkPair(String firstTrackletId, String secondTrackletId, long observedAtUs,
                                 String evidence) implements Serializable {
        public CannotLinkPair {
            if (firstTrackletId.compareTo(secondTrackletId) > 0) {
                String swap = firstTrackletId;
                firstTrackletId = secondTrackletId;
                secondTrackletId = swap;
            }
        }
    }
    public record CanonicalEntity(EntityIdentity identity, Map<String, Tracklet> members,
                                  List<VisualReference> visualGallery, List<MergeEdge> effectiveEdges) implements Serializable {}
    public record Change(String revisionId, String rollbackOf, Map<String, Long> beforeVersions,
                         Map<String, Long> afterVersions, Set<String> members, List<String> evidenceRefs,
                         String source) implements Serializable {}
    private record Edit(Set<String> nodes, Map<String, Tracklet> tracks, Map<String, MergeEdge> edges,
                        Change change) implements Serializable {}

    private final String scenarioId, runId, prefix;
    private final int galleryCapacity;
    private final Map<String, Tracklet> tracklets = new LinkedHashMap<>();
    private final Map<String, Long> versions = new LinkedHashMap<>();
    private final Map<String, MergeEdge> edges = new LinkedHashMap<>();
    private final Map<String, String> parent = new LinkedHashMap<>();
    private final Map<String, Edit> audit = new LinkedHashMap<>();
    private final Map<String, ArrayDeque<VisualReference>> gallery = new LinkedHashMap<>();
    private final Map<String, TrackletIdentity> fragments = new LinkedHashMap<>();
    private final Map<String, String> publicLabels = new LinkedHashMap<>();
    private final Map<String, CannotLinkPair> cannotLinks = new LinkedHashMap<>();
    private long sequence;

    public EntityRegistry(String scenarioId, String runId, int galleryCapacity) {
        this.scenarioId = scenarioId;
        this.runId = runId;
        this.prefix = EntityIdentity.isolationKey(scenarioId, runId);
        this.galleryCapacity = Math.max(0, galleryCapacity);
    }

    void mergeCheckpoint(EntityRegistry other) {
        sequence = Math.max(sequence, other.sequence);
        other.tracklets.forEach(tracklets::putIfAbsent);
        other.fragments.forEach((id, value) -> fragments.merge(id, value,
                (a, b) -> a.trackletVersion() >= b.trackletVersion() ? a : b));
        other.versions.forEach((id, version) -> versions.merge(id, version, Math::max));
        other.edges.forEach((id, edge) -> {
            if (!audit.containsKey(id)) edges.putIfAbsent(id, edge);
        });
        other.audit.forEach(audit::putIfAbsent);
        other.gallery.forEach(gallery::putIfAbsent);
        other.publicLabels.forEach(publicLabels::putIfAbsent);
        other.cannotLinks.forEach(cannotLinks::putIfAbsent);
        rebuild(new LinkedHashSet<>(versions.keySet()));
    }

    public synchronized void register(String id, long time) {
        if (tracklets.putIfAbsent(id, new Tracklet(id, null, TrackPhase.TENTATIVE, time, time)) != null)
            throw new IllegalArgumentException("tracklet_id_reused");
        String key = prefix + "/" + id;
        fragments.put(id, new TrackletIdentity(key, 1, time, "VISION_DETECTION"));
    }

    /** Stable as-of identifier allocated at birth. A tentative projection cannot be merged. */
    synchronized String projectedId(String id) {
        return resolve(id);
    }

    public synchronized String publicLabel(String id) {
        String canonical = resolve(id);
        return canonical == null ? null : publicLabels.get(canonical);
    }

    public synchronized long operatorNumber(String id) {
        return number(publicLabel(id));
    }

    private static long number(String label) {
        return label == null ? 0 : Long.parseLong(label.substring(label.lastIndexOf('#') + 1));
    }

    synchronized void assignOperatorNumber(String id) {
        publicLabels.computeIfAbsent(requireRoot(id), root -> "船 #" + Math.incrementExact(highestOperatorNumber()));
    }

    synchronized long highestOperatorNumber() {
        return tracklets.values().stream().map(Tracklet::homeEntityId).filter(Objects::nonNull)
                .filter(home -> home.equals(root(home))).distinct()
                .mapToLong(home -> number(publicLabels.get(home))).max().orElse(0);
    }

    public synchronized void recordCannotLink(String firstTrackletId, String secondTrackletId,
                                              long timeUs, String evidence) {
        if (firstTrackletId == null || secondTrackletId == null || firstTrackletId.equals(secondTrackletId)) return;
        var pair = new CannotLinkPair(firstTrackletId, secondTrackletId, timeUs, evidence);
        cannotLinks.putIfAbsent(pair.firstTrackletId() + "\u0000" + pair.secondTrackletId(), pair);
    }

    public synchronized List<CannotLinkPair> cannotLinks() { return List.copyOf(cannotLinks.values()); }

    public synchronized boolean canMerge(String firstEntityId, String secondEntityId) {
        String firstRoot = resolve(firstEntityId), secondRoot = resolve(secondEntityId);
        if (firstRoot == null || secondRoot == null || firstRoot.equals(secondRoot)) return false;
        Set<String> firstMembers = members(components(firstRoot)).keySet();
        Set<String> secondMembers = members(components(secondRoot)).keySet();
        return cannotLinks.values().stream().noneMatch(pair ->
                firstMembers.contains(pair.firstTrackletId()) && secondMembers.contains(pair.secondTrackletId())
                        || firstMembers.contains(pair.secondTrackletId()) && secondMembers.contains(pair.firstTrackletId()));
    }

    public synchronized TrackletIdentity fragment(String id) { return fragments.get(id); }

    synchronized void advance(String id) {
        fragments.computeIfPresent(id, (key, value) -> new TrackletIdentity(value.trackletId(),
                Math.incrementExact(value.trackletVersion()), value.createdAtUs(), value.source()));

    }

    public synchronized void observe(String id, long time, String frameRef) {
        var track = tracklets.get(id);
        if (track == null || time < track.lastUs()) return;
        tracklets.put(id, new Tracklet(id, track.homeEntityId(), track.phase(), track.firstUs(), time));
        if (frameRef == null || galleryCapacity == 0) return;
        var refs = gallery.computeIfAbsent(id, key -> new ArrayDeque<>());
        var ref = new VisualReference(frameRef, time);
        if (!ref.equals(refs.peekLast())) refs.addLast(ref);
        while (refs.size() > galleryCapacity) refs.removeFirst();
    }

    public synchronized String confirm(String id, String reusableEntityId) {
        return confirm(id, reusableEntityId, true);
    }

    synchronized String confirm(String id, String reusableEntityId, boolean assignNumber) {
        var track = Objects.requireNonNull(tracklets.get(id));
        if (track.phase() == TrackPhase.CONFIRMED) return resolve(id);
        if (track.phase() != TrackPhase.TENTATIVE) throw new IllegalArgumentException("tracklet_not_tentative");
        String entity = reusableEntityId == null ? newEntity() : requireRoot(reusableEntityId);
        tracklets.put(id, new Tracklet(id, entity, TrackPhase.CONFIRMED, track.firstUs(), track.lastUs()));
        versions.merge(entity, 1L, Long::sum);
        if (assignNumber) assignOperatorNumber(entity);
        return entity;
    }

    public synchronized void retire(String id) {
        var track = tracklets.get(id);
        if (track == null || track.phase() == TrackPhase.SUPPRESSED) return;
        TrackPhase phase = track.phase() == TrackPhase.TENTATIVE ? TrackPhase.SUPPRESSED : TrackPhase.RETIRED;
        tracklets.put(id, new Tracklet(id, track.homeEntityId(), phase, track.firstUs(), track.lastUs()));
    }

    public synchronized Tracklet tracklet(String id) { return tracklets.get(id); }

    public synchronized String resolve(String id) {
        if (id == null) return null;
        var track = tracklets.get(id);
        if (track != null) id = track.homeEntityId();
        return parent.containsKey(id) ? root(id) : null;
    }

    public synchronized Long version(String id) {
        return id == null ? null : versions.get(id);
    }

    public synchronized CanonicalEntity entity(String id) {
        String canonical = resolve(id);
        if (canonical == null) return null;
        var members = new LinkedHashMap<String, Tracklet>();
        var refs = new ArrayList<VisualReference>();
        for (var track : tracklets.values()) {
            if (!canonical.equals(resolve(track.targetId()))) continue;
            members.put(track.targetId(), track);
            var entries = gallery.get(track.targetId());
            if (entries != null) refs.addAll(entries);
        }
        refs.sort(Comparator.comparingLong(VisualReference::timeUs).reversed());
        TrackPhase phase = members.values().stream().anyMatch(t -> t.phase() == TrackPhase.CONFIRMED)
                ? TrackPhase.CONFIRMED : members.values().stream().anyMatch(t -> t.phase() == TrackPhase.RETIRED)
                ? TrackPhase.RETIRED : TrackPhase.SUPPRESSED;
        return new CanonicalEntity(new EntityIdentity(scenarioId, runId, canonical, versions.get(canonical), phase,
                publicLabels.get(canonical)),
                Map.copyOf(members), refs.stream().distinct().limit(galleryCapacity).toList(),
                edges.values().stream().filter(e -> canonical.equals(root(e.source()))).toList());
    }

    public synchronized List<Change> history() { return audit.values().stream().map(Edit::change).toList(); }

    public synchronized Change merge(String revision, String survivor, String source, List<String> refs, String operator) {
        survivor = requireRoot(survivor);
        source = requireRoot(source);
        if (survivor.equals(source)) throw new IllegalArgumentException("same_entity");
        if (!canMerge(survivor, source)) throw new IllegalArgumentException("cannot_link");
        var edit = start(revision, components(survivor, source), refs, operator);
        edges.put(revision, new MergeEdge(revision, survivor, source));
        parent.put(source, survivor);
        return commit(revision, null, edit);
    }

    public synchronized Change split(String revision, String entityId, Set<String> members,
                                     List<String> refs, String operator) {
        String entity = requireRoot(entityId);
        Set<String> component = components(entity);
        var owned = members(component);
        if (members.isEmpty() || !owned.keySet().containsAll(members) || members.size() == owned.size())
            throw new IllegalArgumentException("invalid_split_members");
        var edit = start(revision, component, refs, operator);
        String branch = newEntity();
        component.add(branch);
        for (String member : members) {
            var track = owned.get(member);
            tracklets.put(member, new Tracklet(member, branch, track.phase(), track.firstUs(), track.lastUs()));
        }
        assignOperatorNumber(branch);
        return commit(revision, null, edit);
    }

    public synchronized Change revise(String revision, String id, boolean suppress, List<String> refs, String operator) {
        var track = tracklets.get(id);
        String root = resolve(id);
        if (root == null && (!suppress || track == null)) throw new IllegalArgumentException("missing_dependency");
        Set<String> nodes = root == null ? new LinkedHashSet<>() : components(root);
        var edit = start(revision, nodes, refs, operator);
        if (suppress) {
            if (track == null) throw new IllegalArgumentException("missing_tracklet");
            if (root == null) edit.tracks().put(id, track);
            tracklets.put(id, new Tracklet(id, track.homeEntityId(), TrackPhase.SUPPRESSED, track.firstUs(), track.lastUs()));
        }
        return commit(revision, null, edit);
    }

    public synchronized Change rollback(String revision, String rollbackOf, List<String> refs, String operator) {
        var original = audit.get(rollbackOf);
        if (original == null) throw new IllegalArgumentException("missing_dependency");
        var nodes = new LinkedHashSet<>(original.nodes());
        if (!versionMap(nodes).equals(original.change().afterVersions())
                || original.tracks().entrySet().stream().anyMatch(e -> e.getValue().homeEntityId() == null
                    && tracklets.get(e.getKey()).phase() != TrackPhase.SUPPRESSED))
            throw new IllegalArgumentException("rollback_requires_review");
        // A merge may have released a number now owned by a different vessel.
        // Restoring the old root in that case requires a new operator decision.
        var restoredAliases = original.edges().values().stream().map(MergeEdge::source).collect(java.util.stream.Collectors.toSet());
        var occupied = new HashSet<String>();
        tracklets.values().stream().map(Tracklet::homeEntityId).filter(Objects::nonNull)
                .filter(home -> !nodes.contains(home) && home.equals(root(home)))
                .map(publicLabels::get).filter(Objects::nonNull).forEach(occupied::add);
        for (var home : original.tracks().values().stream().map(Tracklet::homeEntityId).filter(Objects::nonNull).distinct().toList()) {
            String label = publicLabels.get(home);
            if (!restoredAliases.contains(home) && label != null && !occupied.add(label))
                throw new IllegalArgumentException("rollback_requires_review");
        }
        var edit = start(revision, nodes, refs, operator);
        edges.values().removeIf(e -> nodes.contains(e.source()));
        edges.putAll(original.edges());
        original.tracks().forEach((id, before) -> {
            var current = tracklets.get(id);
            edit.tracks().putIfAbsent(id, current);
            TrackPhase phase = before.phase();
            if (phase == TrackPhase.CONFIRMED && current.phase() == TrackPhase.RETIRED) phase = TrackPhase.RETIRED;
            tracklets.put(id, new Tracklet(id, before.homeEntityId(), phase, before.firstUs(), current.lastUs()));
        });
        rebuild(nodes);
        return commit(revision, rollbackOf, edit);
    }

    private Edit start(String revision, Set<String> nodes, List<String> refs, String operator) {
        if (audit.containsKey(revision)) throw new IllegalArgumentException("revision_id_conflict");
        var previousEdges = new LinkedHashMap<String, MergeEdge>();
        edges.forEach((id, e) -> { if (nodes.contains(e.source())) previousEdges.put(id, e); });
        return new Edit(nodes, members(nodes), previousEdges,
                new Change(revision, null, versionMap(nodes), Map.of(), Set.of(), List.copyOf(refs), operator));
    }

    private Change commit(String revision, String rollbackOf, Edit edit) {
        edit.nodes().forEach(id -> versions.merge(id, 1L, Long::sum));
        var change = new Change(revision, rollbackOf, edit.change().beforeVersions(), versionMap(edit.nodes()),
                Set.copyOf(edit.tracks().keySet()), edit.change().evidenceRefs(), edit.change().source());
        audit.put(revision, new Edit(Set.copyOf(edit.nodes()), Map.copyOf(edit.tracks()), Map.copyOf(edit.edges()), change));
        return change;
    }

    private String newEntity() {
        String id = prefix + "/entity/" + ++sequence;
        versions.put(id, 0L);
        parent.put(id, id);
        return id;
    }

    private void rebuild(Set<String> nodes) {
        nodes.forEach(id -> parent.put(id, id));
        edges.values().stream().filter(e -> nodes.contains(e.source()))
                .forEach(e -> parent.put(e.source(), e.survivor()));
    }

    private String requireRoot(String id) {
        String root = resolve(id);
        if (root == null) throw new IllegalArgumentException("missing_dependency");
        return root;
    }

    private String root(String id) {
        String result = id;
        while (!result.equals(parent.get(result))) result = parent.get(result);
        while (!id.equals(result)) id = parent.put(id, result);
        return result;
    }

    private Set<String> components(String... roots) {
        var selected = Set.of(roots);
        var nodes = new LinkedHashSet<String>();
        for (String id : parent.keySet()) if (selected.contains(root(id))) nodes.add(id);
        return nodes;
    }

    private Map<String, Tracklet> members(Set<String> nodes) {
        var found = new LinkedHashMap<String, Tracklet>();
        tracklets.forEach((id, track) -> {
            if (nodes.contains(track.homeEntityId())) found.put(id, track);
        });
        return found;
    }

    private Map<String, Long> versionMap(Set<String> nodes) {
        var result = new LinkedHashMap<String, Long>();
        nodes.forEach(id -> result.put(id, versions.get(id)));
        return Map.copyOf(result);
    }
}
