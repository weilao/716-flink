package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.TargetInvariant;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Event-time relink evidence owned by the run's fast lane and checkpointed with its registry. */
final class RelinkHypothesis implements Serializable {
    enum State { OPEN, COLLECTING, COMMIT_ELIGIBLE, COMMITTED, REJECTED, UNRESOLVED_EXPIRED, INVALIDATED }

    final String id;
    final long validUntil;
    final long reviewUntil;
    long generation = 1;
    long candidateGraphEpoch = 1;
    State state = State.OPEN;
    List<String> candidates = List.of();
    boolean hadCompetition;
    private boolean competing;
    private Map<String, Long> candidateTopology;
    private String discrimination;
    private long firstUs = Long.MIN_VALUE, lastVisionUs = Long.MIN_VALUE, lastRadarUs = Long.MIN_VALUE;
    private int visionBlocks, radarBlocks;
    private final ArrayList<String> evidence = new ArrayList<>();
    Map<String, Long> expectedVersions = Map.of();
    String evidenceDigest;
    String commandId;
    private String localVisualCandidate;
    private String localVisualReference;

    RelinkHypothesis(String id, long validUntil) {
        this(id, validUntil, validUntil);
    }

    RelinkHypothesis(String id, long validUntil, long reviewUntil) {
        this.id = id;
        this.validUntil = validUntil;
        this.reviewUntil = Math.max(validUntil, reviewUntil);
    }

    boolean terminal() {
        return switch (state) {
            case COMMITTED, REJECTED, UNRESOLVED_EXPIRED, INVALIDATED -> true;
            default -> false;
        };
    }

    boolean expire(long now) {
        if (terminal() || now < reviewUntil) return false;
        state = State.UNRESOLVED_EXPIRED;
        return true;
    }

    boolean updateGraph(List<String> next, boolean competition) {
        return updateGraph(next, competition, Map.of());
    }

    boolean updateGraph(List<String> next, boolean competition, Map<String, Long> topology) {
        if (terminal()) return false;
        next = next.stream().distinct().sorted().toList();
        boolean changed = state != State.OPEN && (!candidates.equals(next) || competing != competition
                || candidateTopology != null && !candidateTopology.equals(topology));
        if (changed) {
            generation++;
            candidateGraphEpoch++;
            resetEvidence();
        }
        candidates = next;
        candidateTopology = Map.copyOf(topology);
        competing = competition;
        hadCompetition |= competition;
        state = State.COLLECTING;
        return changed;
    }

    boolean interrupt() {
        if (firstUs == Long.MIN_VALUE) return false;
        generation++;
        resetEvidence();
        state = State.COLLECTING;
        return true;
    }

    private void resetEvidence() {
        firstUs = lastVisionUs = lastRadarUs = Long.MIN_VALUE;
        visionBlocks = radarBlocks = 0;
        evidence.clear();
        discrimination = null;
        localVisualCandidate = localVisualReference = null;
        expectedVersions = Map.of();
        evidenceDigest = commandId = null;
    }

    void record(long time, Long freshVision, Long freshRadar) {
        if (state != State.COLLECTING || time >= validUntil) return;
        if (firstUs == Long.MIN_VALUE) firstUs = time;
        if (freshVision != null && (lastVisionUs == Long.MIN_VALUE || freshVision - lastVisionUs >= 65_000)) {
            lastVisionUs = freshVision;
            if (++visionBlocks <= 5) evidence.add("vision:" + freshVision);
        }
        if (freshRadar != null && (lastRadarUs == Long.MIN_VALUE || freshRadar - lastRadarUs >= 55_000)) {
            lastRadarUs = freshRadar;
            if (++radarBlocks <= 4) evidence.add("radar:" + freshRadar);
        }
    }

    void distinguish(String evidenceRef) {
        if (discrimination == null) discrimination = evidenceRef;
    }

    boolean competing() { return competing; }

    boolean recordLocalVisualSupport(String candidate, double score, double spread, int pairs, String reference, long time) {
        if (state != State.COLLECTING || time >= validUntil || candidates.size() != 1
                || !candidates.get(0).equals(candidate) || score < .90 || spread > .10 || pairs < 2
                || reference == null || reference.isBlank()) return false;
        localVisualCandidate = candidate;
        localVisualReference = reference;
        if (!evidence.contains(reference)) evidence.add(reference);
        if (hadCompetition) distinguish(reference);
        return true;
    }

    boolean hasLocalVisualSupport(String candidate) {
        return candidate != null && candidate.equals(localVisualCandidate) && localVisualReference != null;
    }

    boolean ready(long now) { return ready(now, false); }

    boolean ready(long now, boolean isolatedVisionBridge) {
        return state == State.COLLECTING && !competing && (!hadCompetition || discrimination != null)
                && candidates.size() == 1 && now < validUntil
                && visionBlocks >= 5 && (radarBlocks >= 4 || isolatedVisionBridge && !hadCompetition) && now - firstUs >= 300_000;
    }

    List<String> seal(Map<String, Long> versions, String sourceAnchor) {
        var references = new ArrayList<>(evidence);
        references.add(sourceAnchor);
        if (discrimination != null) references.add(discrimination);
        references.add(id + "/" + generation + "/" + candidateGraphEpoch + "/" + validUntil);
        evidenceDigest = TargetInvariant.digest(references);
        expectedVersions = Map.copyOf(versions);
        commandId = id + "/commit/" + generation + "/" + evidenceDigest.substring(0, 16);
        state = State.COMMIT_ELIGIBLE;
        return List.copyOf(references);
    }
}
