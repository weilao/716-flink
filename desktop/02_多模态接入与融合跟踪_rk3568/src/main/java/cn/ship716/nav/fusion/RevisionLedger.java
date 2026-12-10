package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.RevisionCommand;
import cn.ship716.nav.contract.RevisionReceipt;
import java.io.Serializable;
import java.util.*;
import java.util.function.ToLongFunction;

/** Idempotency journal and reverse-indexed dependency queue for one run. */
public final class RevisionLedger implements Serializable {
    private static final long serialVersionUID = -7207830484350124513L;
    public record Pending(String id, RevisionCommand command, Set<String> dependencies,
                          long deadlineUs, boolean confirmed) implements Serializable {
        public Pending { dependencies = Set.copyOf(dependencies); }
    }
    public record Enqueue(boolean accepted, Pending evicted) implements Serializable {}
    private record Entry(RevisionCommand command, RevisionReceipt receipt) implements Serializable {}
    private final int capacity;
    // Keep final entries for the whole run, including all checkpoint replays.
    private final Map<String, Entry> entries = new LinkedHashMap<>();
    private final Map<String, Pending> pending = new LinkedHashMap<>();
    private final Map<String, Set<String>> byDependency = new LinkedHashMap<>();

    public RevisionLedger(int capacity) { this.capacity = Math.max(0, capacity); }

    public RevisionReceipt receipt(String id) {
        var entry = entries.get(id);
        return entry == null ? null : entry.receipt();
    }

    public boolean conflicts(String id, RevisionCommand command) {
        var entry = entries.get(id);
        return entry != null && !samePayload(entry.command(), command);
    }

    private static boolean samePayload(RevisionCommand a, RevisionCommand b) {
        if (a == null || b == null) return a == b;
        if (a.equals(b)) return true;
        return Objects.equals(a.scenarioId(), b.scenarioId())
                && Objects.equals(a.runId(), b.runId())
                && Objects.equals(a.clipId(), b.clipId())
                && Objects.equals(a.operation(), b.operation())
                && Objects.equals(a.targetId(), b.targetId())
                && Objects.equals(a.canonicalTrackId(), b.canonicalTrackId())
                && Objects.equals(a.candidateTrackId(), b.candidateTrackId())
                && a.eventTimeUs() == b.eventTimeUs()
                && a.expectedVersion() == b.expectedVersion()
                && Objects.equals(a.expectedCanonicalVersion(), b.expectedCanonicalVersion())
                && Objects.equals(a.expectedEntityVersions(), b.expectedEntityVersions())
                && Objects.equals(a.scope(), b.scope())
                && Objects.equals(a.targetInvariant(), b.targetInvariant())
                && Objects.equals(a.expiresAtUs(), b.expiresAtUs())
                && Objects.equals(a.confidence(), b.confidence())
                && Objects.equals(a.sourceAnomaly(), b.sourceAnomaly())
                && Objects.equals(a.payloadHash(), b.payloadHash())
                && Objects.equals(a.evidenceRefs(), b.evidenceRefs())
                && Objects.equals(a.rollbackOf(), b.rollbackOf());
    }
    void enrich(String id, RevisionReceipt receipt) {
        var entry = entries.get(id);
        if (entry != null) entries.put(id, new Entry(entry.command(), receipt));
    }

    public void record(String id, RevisionCommand command, RevisionReceipt receipt) {
        if (conflicts(id, command)) throw new IllegalArgumentException("revision_id_conflict");
        var previous = receipt(id);
        if (previous != null && previous.finalized()) return;
        entries.put(id, new Entry(command, receipt));
        if (receipt.finalized()) remove(id);
    }

    public Enqueue enqueue(Pending request) {
        if (pending.containsKey(request.id())) {
            remove(request.id());
        }
        Pending evicted = null;
        if (pending.size() >= capacity) {
            if (!request.confirmed()) return new Enqueue(false, null);
            evicted = pending.values().stream().filter(p -> !p.confirmed()).findFirst().orElse(null);
            if (evicted == null) return new Enqueue(false, null);
            remove(evicted.id());
        }
        index(request);
        return new Enqueue(true, evicted);
    }

    private void index(Pending request) {
        pending.put(request.id(), request);
        for (String dependency : request.dependencies()) {
            byDependency.computeIfAbsent(dependency, ignored -> new LinkedHashSet<>()).add(request.id());
        }
    }

    public List<Pending> ready(Collection<String> dependencies, ToLongFunction<RevisionCommand> clock) {
        var ids = new LinkedHashSet<String>();
        pending.values().forEach(p -> { if (p.deadlineUs() < clock.applyAsLong(p.command())) ids.add(p.id()); });
        for (String dependency : dependencies) ids.addAll(byDependency.getOrDefault(dependency, Set.of()));
        return ids.stream().map(pending::get).toList();
    }

    List<Pending> pendingRequests() { return List.copyOf(pending.values()); }

    void mergeCheckpoint(RevisionLedger other) {
        other.entries.forEach((id, entry) -> {
            var current = entries.get(id);
            if (current == null || samePayload(current.command(), entry.command())
                    && !current.receipt().finalized() && (entry.receipt().finalized()
                            || entry.receipt().emittedAtUs() > current.receipt().emittedAtUs())) {
                entries.put(id, entry);
                if (entry.receipt().finalized()) remove(id);
            }
        });
        other.pending.forEach((id, request) -> {
            var entry = entries.get(id);
            if (!pending.containsKey(id) && !entry.receipt().finalized() && !conflicts(id, request.command())) {
                index(request);
            }
        });
    }

    public Pending pending(String id) { return pending.get(id); }

    private void remove(String id) {
        var request = pending.remove(id);
        if (request == null) return;
        for (String dependency : request.dependencies()) {
            var ids = byDependency.get(dependency);
            ids.remove(id);
            if (ids.isEmpty()) byDependency.remove(dependency);
        }
    }

    static boolean versionsMatch(Map<String, Long> expected, EntityRegistry registry) {
        return expected.entrySet().stream().allMatch(e -> Objects.equals(e.getValue(), registry.version(e.getKey())));
    }
}
