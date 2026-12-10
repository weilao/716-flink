package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.AlertState;
import cn.ship716.nav.contract.DecisionAuditEvent;
import cn.ship716.nav.contract.TargetInvariant;
import cn.ship716.nav.contract.TrackSnapshot;
import cn.ship716.nav.contract.BoxEstimate;
import cn.ship716.nav.contract.StateCovariance;
import cn.ship716.nav.contract.AssociationExplanation;
import cn.ship716.nav.contract.EntityIdentityState;
import cn.ship716.nav.contract.TrackLifecycle;
import cn.ship716.nav.contract.ObservationCoverage;

import cn.ship716.nav.contract.AnomalyEvent;

import cn.ship716.nav.contract.DetectionBox;
import cn.ship716.nav.contract.CameraMotionEstimate;

import cn.ship716.nav.contract.DetectionResult;

import cn.ship716.nav.contract.FastSinkEvent;

import cn.ship716.nav.contract.FusionConfig;

import cn.ship716.nav.contract.RevisionCommand;

import cn.ship716.nav.contract.RevisionReceipt;

import cn.ship716.nav.contract.SlowSinkEvent;

import cn.ship716.nav.contract.TrackState;

import cn.ship716.nav.replay.NavInputEvent;

import java.io.Serializable;
import cn.ship716.nav.contract.EntityIdentity;
import cn.ship716.nav.contract.EntityIdentity.TrackPhase;
import cn.ship716.nav.contract.ModalityState;
import cn.ship716.nav.contract.ModalityState.AlertQuality;
import cn.ship716.nav.contract.ModalityState.AlertTransition;
import cn.ship716.nav.contract.RadarSweepEvent;
import cn.ship716.nav.contract.RadarPoint;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.ArrayDeque;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import java.util.ArrayList;

import java.util.Iterator;
import java.util.HashMap;

import java.util.LinkedHashMap;

import java.util.List;

import java.util.Map;

import java.util.Objects;

final class FusionEngine implements Serializable {
    private static final long serialVersionUID = 6640919103958360557L;

    interface Outputs {

        void urgent(FastSinkEvent alert) throws Exception;

        /** Physical warning while the entity has no authority binding. */
        default void provisionalRisk(FastSinkEvent alert) throws Exception {}

        void tracks(FrameTracks frame) throws Exception;

        void anomaly(AnomalyEvent anomaly) throws Exception;
        default void relinkReview(AnomalyEvent anomaly) throws Exception {}

        void update(SlowSinkEvent update) throws Exception;

    }

    private record Observation(DetectionBox box, RadarBoxClusterer.Cluster cluster,

                               List<RadarBoxClusterer.Cluster> candidates, String conflict, double rangePenalty,
                               AssociationExplanation explanation) {
        Observation(DetectionBox box, RadarBoxClusterer.Cluster cluster, List<RadarBoxClusterer.Cluster> candidates,
                    String conflict, double rangePenalty) {
            this(box, cluster, candidates, conflict, rangePenalty, null);
        }
    }

    private static final long MAX_VISUAL_CHAIN_US = 300_000;
    private static final long RADAR_BRIDGE_US = 240_000;
    private static final long VISUAL_RELINK_RADAR_WAIT_US = 650_000;
    private static final double IMAGE_NIS_LIMIT = 18.42;
    private static final double BIRTH_AND_MISS = 1.18;
    private static final double ASSIGNMENT_MARGIN = 0.075;

    private static final double MAX_RANGE_JUMP_M = 12.0;

    private static final double MAX_RADIAL_SPEED = ConstantVelocityKalmanFilter.MAX_RADIAL_SPEED;

    private record RelinkCandidate(String id, long version, long proposedAtUs) implements Serializable {}

    private static final class Track implements Serializable {
        private static final long serialVersionUID = 3231454847389329595L;


        final String id;

        String canonicalId;
        boolean ambiguousRelink;
        String dormantCandidate;
        RelinkHypothesis hypothesis;
        Long firstRadarUs;
        Double firstRange, firstRate;
        boolean competitionAtBirth;
        Long lastConflictRelinkUs;

        final ConstantVelocityKalmanFilter filter;

        final Admission vision = new Admission();
        final Admission radar = new Admission();
        final ArrayDeque<GateSample> gates = new ArrayDeque<>();
        ModalityState modality = ModalityState.UNKNOWN;
        Long lastVisionUs;
        Double range, uncertainty, rangeRate, radarError;
        AnomalyEvent.Type lastQuadrant;

        final int classId;

        final String className;

        long revision, lastIdentityRevision, lastDetectionUs;

        int age, missed, missingRadarFrames;
        int visionMeasurements;

        Double radarOffsetU, radarOffsetV, lastRangeM, lastBearingDeg;

        Long lastRadarSweepTime;

        final Map<String, RelinkCandidate> candidates = new LinkedHashMap<>();

        private ArrayDeque<ImageMotion.Sample> imageSamples;
        private ArrayDeque<EvidenceRingBuffer.Evidence> measuredKeyframes;
        private ArrayDeque<EvidenceRingBuffer.Evidence> spacedKeyframes;
        private ArrayList<EvidenceRingBuffer.Evidence> representativeKeyframes;
        final DetectionBox birthBox;
        DetectionBox lastBox;
        DetectionBox previousBox;
        Long previousDetectionUs;
        long lastRelinkReviewEpoch = Long.MIN_VALUE;
        long lastRelinkReviewUs = Long.MIN_VALUE;
        int relinkSamplesSubmitted;
        double edgeExitScore, egoMotionScore, radarContinuityScore, formationScore;
        boolean pendingRiskAlias;

        Track(String id, DetectionBox box, long timeUs, FusionConfig config) {
            this(id, box, timeUs, config, 0, 0);
        }

        Track(String id, DetectionBox box, long timeUs, FusionConfig config,
              double egoOffsetX, double egoOffsetY) {

            this.id = id;

            canonicalId = id;

            filter = new ConstantVelocityKalmanFilter(box, timeUs, config);

            classId = box.classId();

            className = box.className();

            lastDetectionUs = timeUs;

            birthBox = lastBox = box;
            recordImage(timeUs, box, egoOffsetX, egoOffsetY);

        }

        void recordImage(long time, DetectionBox box) { recordImage(time, box, 0, 0); }

        void recordImage(long time, DetectionBox box, double egoOffsetX, double egoOffsetY) {
            if (imageSamples == null) imageSamples = new ArrayDeque<>();
            if (!imageSamples.isEmpty() && time - imageSamples.getLast().time() < 25_000) return;
            imageSamples.addLast(new ImageMotion.Sample(time, box, egoOffsetX, egoOffsetY));
            while (imageSamples.size() > 41 || time - imageSamples.getFirst().time() > 1_000_000)
                imageSamples.removeFirst();
        }

        void rememberMeasuredKeyframe(EvidenceRingBuffer.Evidence evidence, int frameWidth, int frameHeight) {
            if (measuredKeyframes == null) measuredKeyframes = new ArrayDeque<>();
            long time = evidence.track().eventTimeUs();
            if (!measuredKeyframes.isEmpty()
                    && time - measuredKeyframes.getLast().track().eventTimeUs() < 100_000) return;
            measuredKeyframes.addLast(evidence);
            while (measuredKeyframes.size() > 6) measuredKeyframes.removeFirst();
            if (EvidenceBundle.cropGeometry(evidence.bbox(), frameWidth, frameHeight) > 0) {
                if (spacedKeyframes == null) spacedKeyframes = new ArrayDeque<>();
                if (spacedKeyframes.isEmpty() || time - spacedKeyframes.getLast().track().eventTimeUs() >= 450_000) {
                    spacedKeyframes.addLast(evidence);
                    while (spacedKeyframes.size() > 12) spacedKeyframes.removeFirst();
                }
            }
            if (representativeKeyframes == null) representativeKeyframes = new ArrayList<>();
            double quality = EvidenceBundle.cropGeometry(evidence.bbox(), frameWidth, frameHeight);
            if (quality <= 0) return;
            long block = time / 350_000;
            for (var prior : List.copyOf(representativeKeyframes)) {
                if (prior.track().eventTimeUs() / 350_000 != block) continue;
                if (EvidenceBundle.cropGeometry(prior.bbox(), frameWidth, frameHeight) >= quality) return;
                representativeKeyframes.remove(prior);
            }
            representativeKeyframes.add(evidence);
            representativeKeyframes.sort(Comparator.comparingDouble((EvidenceRingBuffer.Evidence e) ->
                    EvidenceBundle.cropGeometry(e.bbox(), frameWidth, frameHeight)).reversed()
                    .thenComparing(Comparator.comparingLong((EvidenceRingBuffer.Evidence e) ->
                            e.track().eventTimeUs()).reversed()));
            while (representativeKeyframes.size() > 8) representativeKeyframes.remove(representativeKeyframes.size() - 1);
        }

        DetectionBox predictedBox() {

            return new DetectionBox(filter.centerX() - filter.width() / 2, filter.centerY() - filter.height() / 2,

                    filter.centerX() + filter.width() / 2, filter.centerY() + filter.height() / 2, 0, classId, className);

        }

    }

    private final FusionConfig config;

    private final String scenarioId, runId, clipId;

    private final TemporalAligner aligner;

    private final Map<String, Track> live = new LinkedHashMap<>();

    private final Map<String, Track> retired = new LinkedHashMap<>();

    private final EntityRegistry entities;
    private final DormantEntityPool dormant;
    private final RadarBackgroundModel radarBackground = new RadarBackgroundModel();
    private final RadarFootprintAssociation radarFootprints = new RadarFootprintAssociation();
    private long commitSequence;
    private long lastRiskSweepUs = Long.MIN_VALUE;
    private long frameCadenceUs;
    private long lastCameraFrameIndex = Long.MIN_VALUE;
    private double cumulativeEgoOffsetX, cumulativeEgoOffsetY;
    private double currentEgoDx, currentEgoDy, currentEgoConfidence;
    private int imageWidthPx, imageHeightPx;
    private long analyzedSweepUs = Long.MIN_VALUE;
    private List<RadarBoxClusterer.Cluster> currentRadarClusters = List.of(), shadowRadarClusters = List.of();
    private List<RadarBackgroundModel.Assessment> currentRadarPointAssessments = List.of();
    private final RevisionLedger ledger;
    private final Map<String, CloseRangeAlertStateMachine> alerts = new LinkedHashMap<>();
    private final Map<String, Suppression> suppressions = new LinkedHashMap<>();

    private record Suppression(String trackId, Track track, boolean wasLive,
                               CloseRangeAlertStateMachine risk) implements Serializable {}
    private final Map<String, ModalityAssessment> assessments = new LinkedHashMap<>();
    private final Map<String, AssessmentEdit> assessmentHistory = new LinkedHashMap<>();
    private final Set<String> rolledBackAssessments = new LinkedHashSet<>();
    private final TreeMap<Long, RawSweep> rawSweeps = new TreeMap<>();
    private final Set<String> changedDependencies = new LinkedHashSet<>();

    private record RawSweep(RadarSweepEvent sweep, Set<Integer> bound, boolean truncated, boolean late) implements Serializable {}
    private record GateSample(long time, String vision, String radar, Long sweepTime) implements Serializable {}
    private record RangeInterval(double center, double halfWidth, Double ttcLower, Double ttcUpper) {}
    private record Trust(double score, long fromUs, long untilUs) implements Serializable {}
    private record Blind(long fromUs, long untilUs, double low, double high, double confidence) implements Serializable {}
    private record ModalityAssessment(Trust vision, Trust radar, Blind blind) implements Serializable {}
    private record AssessmentEdit(String entity, ModalityAssessment previous) implements Serializable {}

    private static final class Admission implements Serializable {
        private long first, last = Long.MIN_VALUE;
        private int count;
        void record(long time, long freshness) {
            if (time <= last) return;
            if (last == Long.MIN_VALUE || time - last > freshness) { first = time; count = 0; }
            last = time;
            count++;
        }
        boolean ready(FusionConfig config) {
            return count >= Math.max(2, config.admissionMinObservations)
                    && last - first >= config.admissionMinDurationUs;
        }
        boolean recovered(long hysteresis) { return count > 0 && last - first >= hysteresis; }
        boolean corroborated(FusionConfig config) { return count >= 2 && last > first; }
        void interrupt() { count = 0; last = Long.MIN_VALUE; }
    }

    EntityRegistry entityRegistry() { return entities; }
    RevisionLedger revisionLedger() { return ledger; }

    private long sequence, latestFrameTimeUs, latestArrivalUs;

    private int untrackedMissingRadarFrames, detectionMissingFrames;

    FusionEngine(FusionConfig config, String scenarioId, String runId, String clipId, long startUs) {

        this(config, scenarioId, runId, clipId, startUs, false);
    }

    FusionEngine(FusionConfig config, String scenarioId, String runId, String clipId, long startUs,
                 boolean explicitInputEnd) {
        this(config, scenarioId, runId, clipId, startUs, explicitInputEnd, null);
    }

    private FusionEngine(FusionConfig config, String scenarioId, String runId, String clipId, long startUs,
                         boolean explicitInputEnd, FusionEngine previous) {
        this.config = config;
        this.dormant = new DormantEntityPool(256, config.maxOcclusionGapUs);
        imageWidthPx = config.frameWidthPx;
        imageHeightPx = config.frameHeightPx;

        this.scenarioId = scenarioId;

        this.runId = runId;

        this.clipId = clipId;

        aligner = new TemporalAligner(config, startUs, explicitInputEnd);
        entities = previous == null ? new EntityRegistry(scenarioId, runId, config.imageGalleryMaxEntries) : previous.entities;
        ledger = previous == null ? new RevisionLedger(config.pendingResolutionCapacity) : previous.ledger;
        if (previous != null) {
            suppressions.putAll(previous.suppressions);
            assessments.putAll(previous.assessments);
            assessmentHistory.putAll(previous.assessmentHistory);
            rolledBackAssessments.addAll(previous.rolledBackAssessments);
            changedDependencies.addAll(previous.changedDependencies);
            boolean continuous = startUs >= previous.latestFrameTimeUs
                    && startUs - previous.latestFrameTimeUs <= config.maxOcclusionGapUs;
            if (continuous) {
                live.putAll(previous.live);
                retired.putAll(previous.retired);
                alerts.putAll(previous.alerts);
                untrackedMissingRadarFrames = previous.untrackedMissingRadarFrames;
                detectionMissingFrames = previous.detectionMissingFrames;
            } else {
                previous.live.keySet().forEach(this::retireIdentity);
            }
        }

        latestFrameTimeUs = startUs;

        latestArrivalUs = startUs;

    }

    FusionEngine nextClip(String clip, long startUs) {
        return new FusionEngine(config, scenarioId, runId, clip, startUs, aligner.explicitInputEnd(), this);
    }

    FusionEngine mergeCheckpoint(FusionEngine other) {
        var newer = latestArrivalUs >= other.latestArrivalUs ? this : other;
        var older = newer == this ? other : this;
        newer.mergeRunHistory(older);
        if (newer.clipId.equals(older.clipId)) {
            newer.sequence = Math.max(newer.sequence, older.sequence);
            older.rawSweeps.forEach(newer.rawSweeps::putIfAbsent);
        }
        return newer;
    }

    void mergeRunHistory(FusionEngine other) {
        commitSequence = Math.max(commitSequence, other.commitSequence);
        entities.mergeCheckpoint(other.entities);
        ledger.mergeCheckpoint(other.ledger);
        other.suppressions.forEach(suppressions::putIfAbsent);
        other.assessments.forEach(assessments::putIfAbsent);
        other.assessmentHistory.forEach(assessmentHistory::putIfAbsent);
        rolledBackAssessments.addAll(other.rolledBackAssessments);
        changedDependencies.addAll(other.changedDependencies);
    }

    void retryPending(Outputs outputs) throws Exception {
        retryPending(changedDependencies, Math.max(latestFrameTimeUs, latestArrivalUs), outputs);
    }

    void absorbReceipt(RevisionCommand command, RevisionReceipt receipt, Outputs outputs) throws Exception {
        String id = revisionKey(command);
        boolean wasPending = ledger.pending(id) != null;
        ledger.record(id, command, receipt.finalized() ? receipt : new RevisionReceipt(receipt.scenarioId(),
                receipt.runId(), receipt.clipId(), receipt.commandId(), receipt.targetId(), receipt.eventTimeUs(),
                receipt.emittedAtUs(), receipt.status(), receipt.reason(), receipt.version(), receipt.revisionId(),
                receipt.scope(), receipt.canonicalEntityIds(), receipt.beforeVersions(), receipt.afterVersions(),
                receipt.decisionRef(), receipt.rollbackOf(), true, receipt.decisionAudit()));
        if (wasPending) outputs.update(structuralEvent(ledger.receipt(id), null, null));
    }

    EvidenceRingBuffer.ClipKey evidenceKey() { return new EvidenceRingBuffer.ClipKey(scenarioId, runId, clipId); }

    long latestFrameTimeUs() { return latestFrameTimeUs; }
    int imageWidth() { return imageWidthPx; }
    int imageHeight() { return imageHeightPx; }

    Map<String, Long> candidatesFor(String target) {

        Track current = live.get(target);

        var versions = new LinkedHashMap<String, Long>();

        if (current != null) current.candidates.forEach((id, proposal) -> {
            Track candidate = retired.get(id);
            if (candidate != null && latestFrameTimeUs < memoryExpiresAt(candidate))
                versions.put(id, proposal.version());
        });

        return versions;

    }

    Map<String, Long> reviewCandidatesFor(String target) {
        var versions = new TreeMap<String, Long>();
        var current = tracked(target);
        if (current != null && current.hypothesis != null && !current.hypothesis.terminal()) {
            for (String id : current.hypothesis.candidates) {
                var candidate = tracked(id);
                if (candidate != null) versions.put(id, candidate.revision);
            }
        }
        return current == null || current.hypothesis == null ? candidatesFor(target) : versions;
    }

    List<EvidenceRingBuffer.Evidence> relinkHistory(List<EvidenceRingBuffer.Evidence> history, String target,
                                                   Set<String> candidates, long asOfUs) {
        var subjects = new LinkedHashSet<>(candidates);
        subjects.add(target);
        var candidateRoots = new LinkedHashSet<String>();
        candidates.stream().map(entities::resolve).filter(Objects::nonNull).forEach(candidateRoots::add);
        for (var prior : retired.values())
            if (candidateRoots.contains(entities.resolve(prior.id))) subjects.add(prior.id);
        var combined = new LinkedHashSet<EvidenceRingBuffer.Evidence>();
        history.stream().filter(e -> subjects.contains(e.track().targetId())).forEach(combined::add);
        for (String id : subjects) {
            var fragment = tracked(id);
            if (fragment == null) continue;
            if (fragment.measuredKeyframes != null) fragment.measuredKeyframes.stream()
                    .filter(e -> e.track().eventTimeUs() <= asOfUs && clipId.equals(e.track().clipId()))
                    .forEach(combined::add);
            if (fragment.representativeKeyframes != null) fragment.representativeKeyframes.stream()
                    .filter(e -> e.track().eventTimeUs() <= asOfUs && clipId.equals(e.track().clipId()))
                    .forEach(combined::add);
            if (fragment.spacedKeyframes != null) fragment.spacedKeyframes.stream()
                    .filter(e -> e.track().eventTimeUs() <= asOfUs && clipId.equals(e.track().clipId()))
                    .forEach(combined::add);
        }
        return combined.stream().sorted(Comparator.comparingLong(
                (EvidenceRingBuffer.Evidence e) -> e.track().eventTimeUs())
                .thenComparing(e -> e.track().targetId())).toList();
    }

    EvidenceBundle reviewEvidence(ReviewInput input, long asOfUs) {
        var current = tracked(input.anomaly().targetId());
        var h = current == null || input.anomaly().type() != AnomalyEvent.Type.OCCLUSION_RELINK
                ? null : current.hypothesis;
        var hypothesis = h == null ? null : new EvidenceBundle.Hypothesis(h.id, h.generation,
                h.candidateGraphEpoch, h.competing(), h.candidates, h.validUntil);
        var residuals = new ArrayList<EvidenceBundle.Physics>();
        var versions = new TreeMap<String, Long>();
        if (current != null) versions.put(current.id, current.revision);
        if (current != null && h != null) for (String id : h.candidates) {
            var old = tracked(id);
            if (old == null) continue;
            versions.put(id, old.revision);
            long born = entities.tracklet(current.id).firstUs();
            double dt = (born - old.lastDetectionUs) / 1_000_000.0;
            double dx = centerX(current.birthBox) - centerX(old.lastBox);
            double dy = centerY(current.birthBox) - centerY(old.lastBox);
            double scale = Math.log(boxArea(current.birthBox) / boxArea(old.lastBox));
            boolean contradictoryRadar = contradictoryBridgeRadar(old, current);
            String currentRoot = entities.resolve(current.id);
            String previousRoot = entities.resolve(old.id);
            boolean forbidden = currentRoot != null && previousRoot != null
                    && !entities.canMerge(currentRoot, previousRoot);
            var proposal = current.candidates.get(id);
            boolean plausible = proposal != null && proposal.proposedAtUs() <= input.anomaly().eventTimeUs();
            boolean radarBridge = hasRadarBridge(old, current);
            double[] oldEgo = ImageMotion.egoOffsetAt(old.imageSamples, old.lastDetectionUs);
            double[] currentEgo = ImageMotion.egoOffsetAt(current.imageSamples, input.anomaly().eventTimeUs());
            boolean edgeConflict = edgeReturnContradiction(old, current, born);
            residuals.add(new EvidenceBundle.Physics(id, !h.terminal() && (plausible || radarBridge)
                    && !contradictoryRadar && !forbidden && !edgeConflict,
                    forbidden ? "cannot_link" : contradictoryRadar ? "radial_motion_contradiction"
                            : edgeConflict ? "edge_return_counter_evidence"
                            : plausible || radarBridge ? null : "outside_reachability_gate",
                    Math.hypot(dx, dy), Double.isFinite(scale) ? scale : null,
                    old.rangeRate == null || current.firstRate == null ? null : current.firstRate - old.rangeRate,
                    Math.round(dt * 1_000_000), currentEgo[0] - oldEgo[0], currentEgo[1] - oldEgo[1]));
        }
        var component = reviewComponent(current, h);
        String key = component.isEmpty() ? Objects.toString(input.anomaly().targetId(), "clip") : component.first();
        if (h != null) {
            var roots = h.candidates.stream().map(entities::resolve).filter(Objects::nonNull).collect(java.util.stream.Collectors.toSet());
            retired.values().stream().filter(prior -> roots.contains(entities.resolve(prior.id)))
                    .map(prior -> prior.id).forEach(component::add);
        }
        return EvidenceBundle.capture(input, asOfUs, hypothesis, key, residuals, versions,
                advisoryTopology(component), imageWidthPx, imageHeightPx);
    }

    private TreeSet<String> reviewComponent(Track current, RelinkHypothesis h) {
        // Partition overlapping active and shared dormant hypotheses as one conflict component.
        var component = new java.util.TreeSet<String>();
        if (current != null) {
            component.add(current.id);
            if (h != null) component.addAll(h.candidates);
            boolean changed;
            do {
                changed = false;
                for (var peer : live.values()) {
                    if (component.contains(peer.id)) continue;
                    if (peer.hypothesis != null && peer.hypothesis.candidates.stream().anyMatch(component::contains)
                            || component.stream().map(live::get).filter(Objects::nonNull)
                            .anyMatch(member -> iou(member.predictedBox(), peer.predictedBox()) >= .25)) {
                        changed |= component.add(peer.id);
                        if (peer.hypothesis != null) changed |= component.addAll(peer.hypothesis.candidates);
                    }
                }
            } while (changed);
        }
        return component;
    }

    private Map<String, EvidenceBundle.AdvisoryMember> advisoryTopology(Set<String> component) {
        var authority = new TreeMap<String, EvidenceBundle.AdvisoryMember>();
        for (String id : component) {
            var member = tracked(id);
            if (member == null) continue;
            String canonical = entities.resolve(id);
            var hypothesis = member.hypothesis;
            boolean collecting = hypothesis != null && !hypothesis.terminal();
            authority.put(id, new EvidenceBundle.AdvisoryMember(live.containsKey(id), canonical, entities.version(canonical),
                    member.lastIdentityRevision, collecting ? hypothesis.id : null,
                    collecting ? hypothesis.generation : 0, collecting ? hypothesis.candidateGraphEpoch : 0));
        }
        return authority;
    }

    boolean advisoryStillCurrent(String target, String hypothesisId, long validUntilUs, long timestampUs,
                                 Map<String, EvidenceBundle.AdvisoryMember> expected) {
        if (timestampUs >= validUntilUs || target == null || !expected.containsKey(target)) return false;
        var track = live.get(target);
        if (track == null) return false;
        var h = hypothesisId == null ? null : track.hypothesis;
        if (hypothesisId != null && (h == null || h.terminal() || !hypothesisId.equals(h.id))) return false;
        // Ordinary measurement revisions never change the advisory topology or identity binding.
        return expected.equals(advisoryTopology(reviewComponent(track, h)));
    }

    private static double boxArea(DetectionBox box) {
        return (box.x2() - box.x1()) * (box.y2() - box.y1());
    }

    boolean reviewStillCurrent(String target, String hypothesisId, long generation, long epoch,
                               long validUntilUs, long timestampUs, Map<String, Long> versions, Map<String, Long> trackVersions) {
        if (timestampUs >= validUntilUs || target == null) return false;
        var track = live.get(target);
        if (track == null) return false;
        for (var version : versions.entrySet()) {
            if (!Objects.equals(entities.version(version.getKey()), version.getValue())) return false;
        }
        for (var version : trackVersions.entrySet()) {
            var candidate = live.get(version.getKey());
            if (candidate == null) candidate = retired.get(version.getKey());
            // Permit ordinary kinematic/measurement revisions while preserving the identity-binding floor.
            if (candidate == null || version.getValue() < candidate.lastIdentityRevision
                    || version.getValue() > candidate.revision) return false;
        }
        if (hypothesisId == null) return track.modality == ModalityState.CROSS_MODAL_CONFLICT;
        var h = track.hypothesis;
        return h != null && !h.terminal() && h.id.equals(hypothesisId) && h.generation == generation
                && h.candidateGraphEpoch == epoch;
    }

    boolean acceptsClip(String clip) { return clipId.equals(clip); }

    void accept(NavInputEvent event, DetectionResult detection, Outputs outputs) throws Exception {
        acceptInternal(event, detection, event.emittedAtUs(), false, outputs, false, false);
    }

    private static final int MAX_PREPARED_SWEEPS = 32;
    private record RadarWork(RadarSweepEvent sweep, RadarBoxClusterer.PreparedRadar prepared) {}
    private transient LinkedHashMap<Long, RadarWork> radarWork;

    void stagePreparedRadar(RadarSweepEvent sweep, RadarBoxClusterer.PreparedRadar prepared) {
        if (prepared == null) return;
        if (radarWork == null) radarWork = new LinkedHashMap<>();
        if (radarWork.containsKey(sweep.eventTimeUs())) return;
        if (radarWork.size() >= MAX_PREPARED_SWEEPS) radarWork.remove(radarWork.keySet().iterator().next());
        radarWork.put(sweep.eventTimeUs(), new RadarWork(sweep, prepared));
    }

    void accept(NavInputEvent event, DetectionResult detection, long processingArrivalClockUs, Outputs outputs) throws Exception {
        accept(event, detection, processingArrivalClockUs, outputs, false);
    }

    void accept(NavInputEvent event, DetectionResult detection, long processingArrivalClockUs,
                Outputs outputs, boolean orderedLane) throws Exception {
        accept(event, detection, processingArrivalClockUs, outputs, orderedLane, false);
    }

    void accept(NavInputEvent event, DetectionResult detection, long processingArrivalClockUs,
                Outputs outputs, boolean orderedLane, boolean uniqueImageTimes) throws Exception {
        acceptInternal(event, detection, processingArrivalClockUs, true, outputs, orderedLane, uniqueImageTimes);
    }

    private void acceptInternal(NavInputEvent event, DetectionResult detection, long arrivalClockUs,
                               boolean processingClock, Outputs outputs, boolean orderedLane, boolean uniqueImageTimes) throws Exception {

        if (!scenarioId.equals(event.scenarioId()) || !runId.equals(event.runId()) || !acceptsClip(event.clipId())) return;
        latestArrivalUs = Math.max(latestArrivalUs, event.emittedAtUs());
        var result = processingClock ? aligner.accept(event, detection, arrivalClockUs, orderedLane, uniqueImageTimes)
                : aligner.accept(event, detection);
        if (event.sweep() != null) captureRadar(event.sweep(), result.lateRadar() != null);

        if (result.lateRadar() != null) {

            var radar = result.lateRadar();

            String detail = processingClock
                    ? "late_reason=" + result.lateReason().name().toLowerCase(java.util.Locale.ROOT)
                        + ";playback_delay_us=" + (radar.emittedAtUs() - radar.eventTimeUs())
                    : "playback_delay_us=" + (radar.emittedAtUs() - radar.eventTimeUs());

            outputs.anomaly(windowed(null, radar.eventTimeUs(), AnomalyEvent.Type.LATE_RADAR,
                    detail, radar.eventTimeUs(), null, null, null, radar, "UNKNOWN", "LATE"));

        }

        process(result.frames(), outputs);
        if (event.sweep() != null && result.lateRadar() == null)
            raiseFromAvailableRadar(event.sweep(), latestArrivalUs, true, outputs);
        if (result.frames().isEmpty()) retryPending(changedDependencies, Math.max(latestFrameTimeUs, latestArrivalUs), outputs);

    }

    void finish(long emittedAtUs, Outputs outputs) throws Exception {
        finishInternal(emittedAtUs, emittedAtUs, false, outputs);
    }

    void finish(long emittedAtUs, long processingArrivalClockUs, Outputs outputs) throws Exception {
        finishInternal(emittedAtUs, processingArrivalClockUs, true, outputs);
    }

    private void finishInternal(long emittedAtUs, long arrivalClockUs, boolean processingClock,
                                Outputs outputs) throws Exception {
        latestArrivalUs = Math.max(latestArrivalUs, emittedAtUs);
        process(processingClock ? aligner.finish(emittedAtUs, arrivalClockUs) : aligner.finish(emittedAtUs), outputs);
        for (Track track : List.copyOf(live.values())) {
            var h = track.hypothesis;
            if (h == null || h.terminal() || h.candidates.isEmpty() || phase(track) != TrackPhase.CONFIRMED
                    || track.relinkSamplesSubmitted >= 3 || track.lastRelinkReviewUs == Long.MIN_VALUE
                    || latestFrameTimeUs >= h.validUntil || track.lastDetectionUs != latestFrameTimeUs
                    || latestFrameTimeUs - track.lastRelinkReviewUs < 120_000) continue;
            submitRelinkReview(track, latestFrameTimeUs, track.lastRadarSweepTime, "final_measured_samples", outputs);
        }
        for (Track track : live.values()) closeHypothesis(track, Math.max(latestFrameTimeUs, emittedAtUs), outputs);
        retryPending(changedDependencies, Math.max(latestFrameTimeUs, latestArrivalUs), outputs);
    }

    void onIdle(Outputs outputs) throws Exception {
        process(aligner.onIdle(), outputs);
        retryPending(changedDependencies, Math.max(latestFrameTimeUs, latestArrivalUs), outputs);
    }

    void onIdle(long processingArrivalClockUs, Outputs outputs) throws Exception {
        process(aligner.onIdle(processingArrivalClockUs), outputs);
        retryPending(changedDependencies, Math.max(latestFrameTimeUs, latestArrivalUs), outputs);
    }

    private void process(List<TemporalAligner.PairedFrame> frames, Outputs outputs) throws Exception {

        if (frames.isEmpty()) return;

        var clusterer = new RadarBoxClusterer(config);

        var anomalies = new ArrayList<AnomalyEvent>();
        var frameOutputs = new Outputs() {
            public void urgent(FastSinkEvent alert) throws Exception { outputs.urgent(alert); }
            public void provisionalRisk(FastSinkEvent alert) throws Exception { outputs.provisionalRisk(alert); }
            public void tracks(FrameTracks frame) throws Exception { outputs.tracks(frame); }
            public void update(SlowSinkEvent update) throws Exception { outputs.update(update); }
            public void anomaly(AnomalyEvent event) { anomalies.add(event); }
            public void relinkReview(AnomalyEvent event) throws Exception { outputs.relinkReview(event); }
        };
        for (var frame : frames) {
            processFrame(frame, clusterer, frameOutputs);
            for (var event : anomalies) {
                var track = live.get(event.targetId());
                var currentGate = track == null ? null : track.gates.peekLast();
                var status = event.evidenceSummary();
                outputs.anomaly(windowed(track, event.eventTimeUs(), event.type(), event.detail(), event.radarSweepTimeUs(),
                        event.candidateTrackId(), event.expectedVersion(), event.candidateVersion(), event.radarSweep(),
                        currentGate == null ? status.visionStatus() : currentGate.vision(),
                        currentGate == null ? status.radarStatus() : currentGate.radar()));
            }
            anomalies.clear();
        }

    }

    private void updateCameraMotion(CameraMotionEstimate estimate, long frameIndex, boolean sampled) {
        currentEgoDx = currentEgoDy = currentEgoConfidence = 0;
        if (estimate != null && estimate.usable()
                && (sampled ? frameIndex > estimate.previousFrameIndex() && frameIndex - estimate.previousFrameIndex() <= 4
                            : estimate.previousFrameIndex() == frameIndex - 1)
                && (lastCameraFrameIndex == Long.MIN_VALUE || estimate.previousFrameIndex() == lastCameraFrameIndex)
                && estimate.confidence() >= config.cameraMotionMinConfidence
                && Math.hypot(estimate.dxPx(), estimate.dyPx()) <= config.cameraMotionMaxShiftPxPerFrame) {
            currentEgoDx = estimate.dxPx();
            currentEgoDy = estimate.dyPx();
            currentEgoConfidence = estimate.confidence();
            imageWidthPx = estimate.imageWidth();
            imageHeightPx = estimate.imageHeight();
            cumulativeEgoOffsetX += currentEgoDx;
            cumulativeEgoOffsetY += currentEgoDy;
        }
        lastCameraFrameIndex = frameIndex;
    }

    private void predictTrack(Track track, long time) {
        double dt = Math.max(0, (time - track.filter.timeUs()) / 1_000_000.0);
        boolean jointRadar = config.usesJointRadarAssociation();
        boolean coasting = jointRadar || track.missed > 0;
        if (jointRadar || track.missed == 1) blendReliableImageVelocity(track, time);
        double damping = coasting ? Math.pow(config.coastVelocityDampingPerSecond, dt) : 1;
        track.filter.predict(time, currentEgoDx, currentEgoDy, currentEgoConfidence, damping);
        double motion = Math.hypot(currentEgoDx, currentEgoDy) / config.cameraMotionMaxShiftPxPerFrame;
        track.egoMotionScore = Math.max(track.egoMotionScore * Math.exp(-dt),
                Math.min(1, motion * currentEgoConfidence));
    }

    private void blendReliableImageVelocity(Track track, long time) {
        var velocity = ImageMotion.robustVelocity(track.imageSamples, time, imageWidthPx, imageHeightPx,
                config.maxImageSpeedPxPerSecond);
        if (velocity != null)
            track.filter.blendImageVelocity(velocity.x(), velocity.y(), Math.min(.85, .75 * velocity.confidence()));
    }

    private void processFrame(TemporalAligner.PairedFrame paired, RadarBoxClusterer clusterer, Outputs outputs) throws Exception {

        var frame = paired.frame();

        long time = frame.eventTimeUs();

        boolean plannedCoast = paired.detection() != null && "live-coast".equals(paired.detection().backend());
        if (plannedCoast) {
            currentEgoDx = currentEgoDy = currentEgoConfidence = 0;
        } else {
            updateCameraMotion(paired.detection() == null ? null : paired.detection().cameraMotion(),
                    frame.frameIndex(), paired.detection() != null && "live-sampled-onnx".equals(paired.detection().backend()));
        }

        if (latestFrameTimeUs > 0 && time > latestFrameTimeUs) {
            long interval = time - latestFrameTimeUs;
            if (frameCadenceUs == 0 || interval <= frameCadenceUs * 3 / 2)
                frameCadenceUs = interval;
        }
        latestFrameTimeUs = Math.max(latestFrameTimeUs, time);

        latestArrivalUs = Math.max(latestArrivalUs, paired.emittedAtUs());

        Long sweepTime = paired.sweep() == null ? null : paired.sweep().eventTimeUs();

        String detectionStatus = paired.detection() == null ? "missing" : paired.detection().status();

        if ("ok".equals(detectionStatus) || "cached".equals(detectionStatus)) {

            detectionMissingFrames = 0;

        } else if (!plannedCoast && ++detectionMissingFrames == 2) {

            missing(null, time, sweepTime, "detection_" + detectionStatus, "MISSING", outputs);

        }

        boolean visionAvailable = "ok".equals(detectionStatus) || "cached".equals(detectionStatus);
        var boxes = visionAvailable ? distinctBoxes(paired.detection().boxes()) : List.<DetectionBox>of();
        if (paired.sweep() != null && paired.sweep().eventTimeUs() != analyzedSweepUs) {
            currentRadarPointAssessments = radarBackground.observe(paired.sweep(), point -> protectedVesselReturn(point, boxes, time));
            boolean suppress = config.usesJointRadarAssociation() && config.suppressPersistentRadarBackground;
            var work = radarWork == null ? null : radarWork.remove(paired.sweep().eventTimeUs());
            var clusters = work == null || work.sweep() != paired.sweep()
                    ? clusterer.clusterSweepAndBackground(paired.sweep(), currentRadarPointAssessments, suppress)
                    : clusterer.clusterSweepAndBackground(work.prepared(), currentRadarPointAssessments, suppress);
            shadowRadarClusters = clusters.shadow();
            currentRadarClusters = clusters.selected();
            analyzedSweepUs = paired.sweep().eventTimeUs();
        }
        List<Observation> observations = boxes.stream().map(box -> observe(box, paired, clusterer)).toList();

        var outputTracks = new ArrayList<FrameTracks.Observation>();

        var evidence = EvidenceRingBuffer.nodeCache();

        var key = evidenceKey();

        evidence.prune(key, time);

        for (var entry : dormant.expire(time))
            audit(outputs, time, "DORMANT_POOL", "EXPIRED", "ttl_elapsed", null, entry.targetId(), null,
                    List.of(entry.entityId()), Map.of(), Map.of());
        for (Track track : retired.values()) predictTrack(track, time);

        List<Track> predicted = new ArrayList<>(live.values());
        for (Track track : predicted) predictTrack(track, time);

        double[][] costs = new double[predicted.size()][observations.size()];
        double[][] projectionPenalties = new double[predicted.size()][observations.size()];
        boolean[] projectionEligible = new boolean[predicted.size()];
        int competingConfirmedTracks = 0;
        for (int row = 0; row < predicted.size(); row++) {
            Track track = predicted.get(row);
            projectionEligible[row] = track.missed == 0 && phase(track) == TrackPhase.CONFIRMED;
            if (projectionEligible[row]) competingConfirmedTracks++;
        }

        Observation[][] pairs = new Observation[predicted.size()][observations.size()];

        for (int row = 0; row < predicted.size(); row++) {

            Track track = predicted.get(row);

            for (int column = 0; column < observations.size(); column++) {

                Observation selected = config.usesJointRadarAssociation() ? observations.get(column)
                        : selectRadar(track, observations.get(column));

                pairs[row][column] = selected;

                projectionPenalties[row][column] = competingConfirmedTracks > 1 && projectionEligible[row]
                        ? measurementProjectionPenalty(track, selected) : 0;
                costs[row][column] = continuityCost(track, selected, time, observations,
                        config.usesJointRadarAssociation() ? visualCost(track, selected.box()) : cost(track, selected),
                        projectionPenalties[row][column]);

            }

        }

        for (int column = 0; column < observations.size(); column++) {
            double bestProjectionPenalty = Double.POSITIVE_INFINITY;
            for (int row = 0; row < predicted.size(); row++) {
                if (projectionEligible[row] && costs[row][column] < BIRTH_AND_MISS)
                    bestProjectionPenalty = Math.min(bestProjectionPenalty, projectionPenalties[row][column]);
            }
            if (!Double.isFinite(bestProjectionPenalty)) continue;
            for (int row = 0; row < predicted.size(); row++) {
                if (projectionEligible[row] && costs[row][column] < BIRTH_AND_MISS)
                    costs[row][column] = Math.max(0, costs[row][column] - bestProjectionPenalty);
            }
        }

        var competition = CompetitionAssignment.resolve(costs, observations.size(), BIRTH_AND_MISS, ASSIGNMENT_MARGIN);
        if (recoverCommonImageMotion(predicted, pairs, costs, competition, time))
            competition = CompetitionAssignment.resolve(costs, observations.size(), BIRTH_AND_MISS, ASSIGNMENT_MARGIN);
        if (!config.usesJointRadarAssociation() && recoverShortOcclusion(predicted, pairs, costs, competition, time))
            competition = CompetitionAssignment.resolve(costs, observations.size(), BIRTH_AND_MISS, ASSIGNMENT_MARGIN);
        var joint = config.usesJointRadarAssociation()
                ? associate(predicted, observations, costs, sweepTime, time) : null;
        int[] matching = joint == null ? competition.matches() : joint.vision();

        boolean[] used = new boolean[observations.size()];

        for (int row = 0; row < matching.length; row++) {
            int column = matching[row];
            if (column >= 0 && discontinuousEarlyObservation(predicted.get(row),
                    observations.get(column).box(), time, observations.size())) matching[row] = -1;
        }
        for (int column : matching) if (column >= 0) used[column] = true;

        var coasts = new ArrayList<Track>();
        var boundClusters = new LinkedHashSet<RadarBoxClusterer.Cluster>();

        for (int row = 0; row < matching.length; row++) {

            Track track = predicted.get(row);

            int column = matching[row];

            if (column >= 0) {

                Observation selected = joint == null ? pairs[row][column] : joint.detections().get(column);
                if (track.firstRadarUs == null && !track.candidates.isEmpty())
                    selected = validateBirthRadar(selected, track.candidates.keySet(), time);

                double weight = ImageMotion.measurementWeight(selected.box(), imageWidthPx, imageHeightPx);
                track.filter.observeBox(selected.box(), config.usesJointRadarAssociation() ? weight : Math.max(.55, weight));

                track.previousBox = track.lastBox;
                track.previousDetectionUs = track.lastDetectionUs;
                track.lastDetectionUs = time;

                track.lastBox = selected.box();
                track.recordImage(time, selected.box(), cumulativeEgoOffsetX, cumulativeEgoOffsetY);
                if (config.usesJointRadarAssociation()) blendReliableImageVelocity(track, time);

                track.missed = 0;

                append(track, reserve(selected, boundClusters), true, paired, sweepTime, observations, outputTracks, outputs);
                if (selected.conflict() != null && (track.lastConflictRelinkUs == null
                        || time - track.lastConflictRelinkUs >= config.maxOcclusionGapUs)) {
                    track.lastConflictRelinkUs = time;
                    evaluateRelink(track, selected, observations, time, false, outputs);
                }

            } else {
                track.missed++;
                coasts.add(track);
            }

        }

        var matchedTracks = new LinkedHashSet<String>();
        for (int row = 0; row < matching.length; row++)
            if (matching[row] >= 0) matchedTracks.add(predicted.get(row).id);

        var birthCandidates = new LinkedHashMap<Integer, Map<String, Long>>();
        for (int column = 0; column < used.length; column++) {
            if (!used[column]) birthCandidates.put(column, relinkCandidates(
                    new Observation(observations.get(column).box(), null, List.of(), null, 0), time,
                    matchedTracks, null));
        }
        var candidateOwners = new HashMap<String, Integer>();
        birthCandidates.values().forEach(candidates -> candidates.keySet().forEach(id ->
                candidateOwners.merge(id, 1, Integer::sum)));

        for (int column = 0; column < used.length; column++) {

            if (used[column]) continue;

            Observation observation = joint == null ? observations.get(column) : joint.detections().get(column);

            String trackId;
            do {
                trackId = clipId + "/track/" + ++sequence;
            } while (entities.tracklet(trackId) != null);

            Track track = new Track(trackId, observation.box(), time, config,
                    cumulativeEgoOffsetX, cumulativeEgoOffsetY);
            var candidates = birthCandidates.getOrDefault(column, Map.of());
            track.competitionAtBirth = competition.ambiguousDetections()[column]
                    || candidates.keySet().stream().anyMatch(id -> candidateOwners.getOrDefault(id, 0) > 1);

            live.put(track.id, track);
            entities.register(track.id, time);
            candidates.forEach((id, version) -> track.candidates.put(id,
                    new RelinkCandidate(id, version, time)));
            track.ambiguousRelink = track.competitionAtBirth || candidates.size() > 1;
            track.dormantCandidate = !track.ambiguousRelink && candidates.size() == 1
                    ? candidates.keySet().iterator().next() : null;
            changedDependencies.add(track.id);

            Observation anchored = candidates.isEmpty() ? observation : validateBirthRadar(observation, candidates.keySet(), time);
            append(track, reserve(anchored, boundClusters), true, paired, sweepTime, observations, outputTracks, outputs);
            audit(outputs, time, "RELINK_TRIGGER", candidates.isEmpty() ? "NOT_TRIGGERED"
                    : track.ambiguousRelink ? "DIAGNOSTIC_ONLY" : "TRIGGERED",
                    candidates.isEmpty() ? "no_candidate_in_dynamic_gate"
                            : track.ambiguousRelink ? "candidate_graph_requires_slow_review" : "unique_candidate_in_dynamic_gate",
                    null, track.id, null, List.copyOf(candidates.keySet()), Map.of(), Map.of());

        }

        var coastOptions = new LinkedHashMap<String, Observation>();
        for (Track coast : coasts) {
            var box = coast.predictedBox();
            coastOptions.put(coast.id, joint == null ? selectRadar(coast, observe(box, paired, clusterer))
                    : joint.coasts().get(coast.id));
        }
        for (Track coast : coasts) {
            var box = coast.predictedBox();
            var selected = coastOptions.get(coast.id);
            boolean separated = live.values().stream().noneMatch(other -> other != coast
                    && iou(box, other.predictedBox()) >= 0.35);
            var claimed = selected.cluster();
            boolean exclusive = coastRadar(coast, selected) && coastOptions.entrySet().stream().noneMatch(entry ->
                    !entry.getKey().equals(coast.id) && sharesReturn(claimed, entry.getValue().cluster()));
            if (exclusive) {
                selected = reserve(selected, boundClusters);
                exclusive = selected.conflict() == null && radarInnovation(coast, selected.cluster());
            }
            boolean radarSupport = exclusive && (separated || independentAnchor(coast, selected.cluster()));
            boolean keepForModality = observations.isEmpty() && config.maxCoastFrames == FusionConfig.DEFAULT_MAX_COAST_FRAMES
                    && coast.lastRadarSweepTime != null && coast.filter.rangeM() != null
                    && time - lastSupport(coast) <= config.visionHoldMaxUs
                    && coast.lastRadarSweepTime <= coast.lastDetectionUs;
            long coastAnchor = config.maxCoastFrames == FusionConfig.DEFAULT_MAX_COAST_FRAMES
                    ? lastSupport(coast) : coast.lastDetectionUs;
            boolean retainForShortReturn = coast.previousDetectionUs != null && phase(coast) == TrackPhase.CONFIRMED
                    && config.maxCoastFrames == FusionConfig.DEFAULT_MAX_COAST_FRAMES
                    && time - coast.lastDetectionUs <= 740_000 && coast.lastRadarSweepTime != null
                    && time - coast.lastRadarSweepTime < config.radarFreshUs
                    && live.size() == 1 && observations.isEmpty();
            if (!radarSupport && !keepForModality && !retainForShortReturn
                    && (time - coastAnchor > coastDurationUs() || !boundedImage(coast))) {
                coastAlert(coast, time, paired.emittedAtUs(), interval(coast, time) != null, outputs);
                retire(coast, time, outputs);
            } else if (!separated && !radarSupport) {
                coastAlert(coast, time, paired.emittedAtUs(), interval(coast, time) != null, outputs);
            } else {
                if (!radarSupport && selected.cluster() != null && selected.conflict() == null)
                    selected = new Observation(box, selected.cluster(), selected.candidates(), "unanchored_radar_coast", 0);
                append(coast, selected, false, paired, sweepTime, observations, outputTracks, outputs);
            }
        }
        for (Track track : List.copyOf(live.values())) {
            if (time - lastSupport(track) > config.maxOcclusionGapUs) {
                coastAlert(track, time, paired.emittedAtUs(), false, outputs);
                retire(track, time, outputs);
            }
        }
        recordFrameCannotLinks(outputTracks, time);
        long reviewRetentionUs = config.maxOcclusionGapUs > Long.MAX_VALUE - config.relinkReviewLeaseUs
                ? Long.MAX_VALUE : config.maxOcclusionGapUs + config.relinkReviewLeaseUs;
        retired.values().removeIf(track -> time - lastSupport(track) > reviewRetentionUs);
        for (Track retiredTrack : retired.values()) {
            coastAlert(retiredTrack, time, paired.emittedAtUs(), interval(retiredTrack, time) != null
                    && time - lastSupport(retiredTrack) <= config.dualCoastMaxUs, outputs);
        }
        if (config.usesRadarTargetObservation() && paired.sweep() != null) {
            radarFootprints.associate(paired.sweep(), outputTracks, shadowRadarClusters, currentRadarPointAssessments,
                    radarBackground, config);
        }
        for (var row : outputTracks) emitQuadrant(live.get(row.track().targetId()), time, sweepTime, outputs);

        if (outputTracks.isEmpty() && sweepTime == null) {

            if (++untrackedMissingRadarFrames == 2) missing(null, time, null, "no_radar_sweep", visionAvailable ? "NO_RETURN" : "MISSING", outputs);

        } else {

            untrackedMissingRadarFrames = 0;

        }

        outputs.tracks(new FrameTracks(scenarioId, runId, clipId, time, paired.emittedAtUs(), frame.frameIndex(),

                frame.frameRef(), sweepTime, paired.detection() == null ? "missing" : paired.detection().status(), outputTracks,

                paired.detection() == null ? null : paired.detection().inferenceMs(),

                paired.detection() == null ? null : paired.detection().backend(),

                paired.detection() == null ? null : paired.detection().httpLatencyMs(), time, sweepTime,
                FrameTracks.visionStatus(detectionStatus),
                paired.sweep() == null ? FrameTracks.SensorStatus.MISSING : FrameTracks.SensorStatus.AVAILABLE,
                sweepTime == null ? List.of() : currentRadarClusters,
                sweepTime == null ? List.of() : currentRadarPointAssessments,
                sweepTime == null ? List.of() : shadowRadarClusters));
        advanceHypotheses(time, sweepTime, outputs);
        retryPending(changedDependencies, Math.max(latestFrameTimeUs, latestArrivalUs), outputs);
    }

    private Observation observe(DetectionBox box, TemporalAligner.PairedFrame paired, RadarBoxClusterer clusterer) {
        if (paired.sweep() == null) return new Observation(box, null, List.of(), null, 0);
        if (config.usesJointRadarAssociation()) return new Observation(box, null, List.of(), null, 0);
        var candidates = clusterer.candidates(box, paired.sweep());
        var selected = RadarBoxClusterer.preferred(candidates, config.clusterPolicy == FusionConfig.ClusterPolicy.KINEMATIC_CONSISTENT
                ? FusionConfig.ClusterPolicy.NEAREST_VALID : config.clusterPolicy);
        return new Observation(box, selected, candidates, null, 0);
    }

    private Observation validateBirthRadar(Observation observation, Set<String> candidates, long time) {
        var cluster = observation.cluster();
        if (cluster == null || !cluster.valid(config)) return observation;
        var anchors = candidates.stream().map(this::tracked).filter(Objects::nonNull)
                .filter(old -> old.lastRadarSweepTime != null && old.lastRangeM != null
                        && old.lastDetectionUs - old.lastRadarSweepTime <= config.radarFreshUs * 2
                        && time - old.lastRadarSweepTime <= config.relinkHardCapUs).toList();
        if (anchors.isEmpty() || anchors.stream().anyMatch(old -> compatibleBirthRange(old, cluster)))
            return observation;
        var replacement = observation.candidates().stream().filter(c -> c.valid(config))
                .filter(c -> anchors.stream().anyMatch(old -> compatibleBirthRange(old, c)))
                .min(Comparator.comparingDouble(RadarBoxClusterer.Cluster::rangeM)).orElse(null);
        return new Observation(observation.box(), replacement == null ? cluster : replacement,
                observation.candidates(), replacement == null ? "unconfirmed_birth_radar" : null, 0);
    }

    private boolean compatibleBirthRange(Track old, RadarBoxClusterer.Cluster cluster) {
        Double expected = old.filter.rangeAt(cluster.radarSweepTimeUs());
        double elapsed = Math.max(0, (cluster.radarSweepTimeUs() - old.lastRadarSweepTime) / 1_000_000d);
        double tolerance = Math.min(MAX_RANGE_JUMP_M, 4 + elapsed * 1.6);
        return expected != null && Math.abs(cluster.rangeM() - expected) <= tolerance;
    }

    private record Joint(int[] vision, List<Observation> detections, Map<String, Observation> coasts) {}
    private record JointRow(Track track, DetectionBox box, boolean measured) {}
    private record JointScore(double cost, Map<String, Double> terms) {}

    /** Mutually exclusive assignments with joint visual/prediction/radar costs. Re-solve the
     * visual assignment against radar ownership so an unavailable cluster cannot lower its cost. */
    private Joint associate(List<Track> tracks, List<Observation> detections, double[][] visual,
                            Long sweepTime, long time) {
        List<RadarBoxClusterer.Cluster> clusters = sweepTime == null ? List.of() : currentRadarClusters;
        var options = new JointScore[tracks.size()][detections.size()][clusters.size()];
        var births = new JointScore[detections.size()][clusters.size()];
        var coasting = new JointScore[tracks.size()][clusters.size()];
        for (int j = 0; j < detections.size(); j++) for (int k = 0; k < clusters.size(); k++)
            births[j][k] = jointScore(new JointRow(null, detections.get(j).box(), true), clusters.get(k), time, null);
        for (int i = 0; i < tracks.size(); i++) {
            var track = tracks.get(i);
            for (int k = 0; k < clusters.size(); k++) {
                var cluster = clusters.get(k);
                coasting[i][k] = jointScore(new JointRow(track, track.predictedBox(), false), cluster, time, null);
                for (int j = 0; j < detections.size(); j++) if (Double.isFinite(visual[i][j]))
                    options[i][j][k] = jointScore(new JointRow(track, detections.get(j).box(), true), cluster, time, visual[i][j]);
            }
        }
        int[] matching = resolveJoint(visual, options, null);
        int[] radar = new int[0];
        double bestCost = Double.POSITIVE_INFINITY;
        int[] bestVision = matching;
        int[] bestRadar = radar;
        for (int round = 0; round < 4; round++) {
            var scores = radarRows(matching, options, births, coasting);
            var matrix = new double[scores.length][clusters.size() + scores.length];
            for (int row = 0; row < scores.length; row++) {
                java.util.Arrays.fill(matrix[row], 0.78); // Cost of taking the explicit no-radar hypothesis.
                for (int k = 0; k < clusters.size(); k++) matrix[row][k] = scores[row][k] == null
                        ? Double.POSITIVE_INFINITY : scores[row][k].cost();
            }
            radar = HungarianMatcher.match(matrix);
            double objective = 0;
            for (int row = 0; row < radar.length; row++) objective += matrix[row][radar[row]];
            for (int i = 0; i < matching.length; i++) objective += matching[i] < 0 ? 2 : visual[i][matching[i]];
            if (objective < bestCost) {
                bestCost = objective;
                bestVision = matching;
                bestRadar = radar;
            }
            int[] resolved = resolveJoint(visual, options, radar);
            if (java.util.Arrays.equals(resolved, matching)) break;
            matching = resolved;
        }
        var rows = radarRows(bestVision, options, births, coasting);
        var associated = new ArrayList<Observation>();
        var coastMap = new LinkedHashMap<String, Observation>();
        for (int j = 0; j < detections.size(); j++) {
            Double continuity = null;
            for (int i = 0; i < bestVision.length; i++) if (bestVision[i] == j) continuity = visual[i][j];
            associated.add(explainJoint(detections.get(j).box(), rows[j], bestRadar[j], clusters, sweepTime, continuity));
        }
        for (int i = 0; i < bestVision.length; i++) if (bestVision[i] < 0) {
            int row = detections.size() + i;
            var track = tracks.get(i);
            coastMap.put(track.id, explainJoint(track.predictedBox(), rows[row], bestRadar[row], clusters, sweepTime, null));
        }
        return new Joint(bestVision, associated, coastMap);
    }

    private static JointScore[][] radarRows(int[] matching, JointScore[][][] options, JointScore[][] births,
                                             JointScore[][] coasting) {
        var rows = new JointScore[births.length + coasting.length][];
        System.arraycopy(births, 0, rows, 0, births.length);
        for (int i = 0; i < matching.length; i++) {
            if (matching[i] >= 0) rows[matching[i]] = options[i][matching[i]];
            rows[births.length + i] = matching[i] < 0 ? coasting[i] : new JointScore[coasting[i].length];
        }
        return rows;
    }

    private static double[][] jointVisualCosts(double[][] visual, JointScore[][][] options, int[] assigned) {
        double[][] result = new double[visual.length][];
        for (int i = 0; i < visual.length; i++) {
            result[i] = visual[i].clone();
            for (int j = 0; j < visual[i].length; j++) if (Double.isFinite(visual[i][j])) {
                double radar = 0.78;
                for (int k = 0; k < options[i][j].length; k++) {
                    var score = options[i][j][k];
                    if (score != null && (assigned == null || assigned[j] == k)) radar = Math.min(radar, score.cost());
                }
                result[i][j] += radar;
            }
        }
        return result;
    }

    private Observation explainJoint(DetectionBox box, JointScore[] row, int index,
                                     List<RadarBoxClusterer.Cluster> clusters, Long sweepTime, Double continuity) {
        boolean matched = index >= 0 && index < clusters.size();
        var terms = new LinkedHashMap<String, Double>();
        if (continuity != null) terms.put("visionPrediction", continuity);
        var eligible = new ArrayList<RadarBoxClusterer.Cluster>();
        for (int k = 0; k < row.length; k++) if (row[k] != null) eligible.add(clusters.get(k));
        if (matched) terms.putAll(row[index].terms());
        String reason = matched ? null : sweepTime == null ? "no_radar_sweep" : clusters.isEmpty()
                ? "no_independent_cluster" : eligible.isEmpty() ? "outside_joint_gate_or_missing_geometry"
                : "radar_assignment_unavailable_or_cost";
        var explanation = new AssociationExplanation("JOINT_INDEPENDENT_RADAR", matched ? row[index].cost() : null,
                terms, reason, sweepTime, matched ? index : null);
        // Lack of a new association has its own reason and does not invalidate prior corroboration.
        return new Observation(box, matched ? clusters.get(index) : null, eligible, null, 0, explanation);
    }

    private boolean protectedVesselReturn(RadarPoint point, List<DetectionBox> boxes, long time) {
        if (!point.inImageFov()) return false;
        for (var track : live.values()) {
            if (track.lastRadarSweepTime == null || track.lastVisionUs == null || track.lastRangeM == null
                    || time - track.lastVisionUs > config.visionFreshUs
                    || time - track.lastRadarSweepTime > config.dualCoastMaxUs) continue;
            Double expected = track.filter.rangeAt(time);
            if (expected == null || Math.abs(point.rangeM() - expected) > config.clusterWidthM) continue;
            var predicted = track.predictedBox();
            if (predicted == null) continue;
            for (var box : boxes) {
                if (Math.abs(centerX(box) - centerX(predicted)) > Math.max(12, (box.x2() - box.x1()) / 2)
                        || Math.abs(centerY(box) - centerY(predicted)) > Math.max(12, (box.y2() - box.y1()) / 2)) continue;
                if (point.u() >= box.x1() && point.u() <= box.x2()
                        && point.v() >= box.y1() && point.v() <= box.y2()) return true;
            }
        }
        return false;
    }

    private static int[] resolveJoint(double[][] visual, JointScore[][][] options, int[] radar) {
        var costs = jointVisualCosts(visual, options, radar);
        int detections = visual.length == 0 ? 0 : visual[0].length;
        return CompetitionAssignment.resolve(costs, detections, BIRTH_AND_MISS, ASSIGNMENT_MARGIN).matches();
    }

    private JointScore jointScore(JointRow row, RadarBoxClusterer.Cluster cluster, long time, Double continuity) {
        if (!cluster.valid(config)) return null;
        var track = row.track();
        var terms = new LinkedHashMap<String, Double>();
        boolean projected = cluster.u() != null && cluster.v() != null;
        boolean hasRadarHistory = track != null && track.lastRangeM != null;
        if (!projected && !hasRadarHistory || !row.measured() && !hasRadarHistory) return null;
        if (projected && row.measured()) {
            var box = row.box();
            double halfWidth = (box.x2() - box.x1()) / 2;
            double halfHeight = (box.y2() - box.y1()) / 2;
            double x = (cluster.u() - centerX(box)) / Math.max(12, halfWidth + config.boxPaddingPx);
            double y = (cluster.v() - centerY(box)) / Math.max(12, halfHeight + config.boxPaddingPx);
            double gate = hasRadarHistory ? 2.0 : 1.65;
            if (Math.abs(x) > gate || Math.abs(y) > gate || Math.hypot(x, y) > gate + 0.25) return null;
            terms.put("visionRadarProjection", Math.min(1, Math.hypot(x, y) / 1.7));
        }
        if (hasRadarHistory) {
            long stamp = cluster.radarSweepTimeUs();
            var expected = track.filter.rangeAt(stamp);
            var variance = track.filter.rangeVarianceAt(stamp);
            if (expected != null && variance != null && cluster.rangeVarianceM2() != null) {
                double residual = Math.abs(cluster.rangeM() - expected);
                double sigma = Math.sqrt(variance + cluster.rangeVarianceM2());
                if (residual > Math.min(MAX_RANGE_JUMP_M, Math.max(2.5, 4 * sigma))) return null;
                terms.put("rangeMahalanobis", Math.min(1, residual / (4 * sigma)));
            }
            if (track.lastBearingDeg != null && cluster.bearingDeg() != null) {
                double angle = Math.abs(Math.IEEEremainder(cluster.bearingDeg() - track.lastBearingDeg, 360));
                double gate = Math.min(22, 4 + 180 / Math.max(8, cluster.rangeM())
                        + 8 * Math.max(0, (stamp - track.lastRadarSweepTime) / 1e6));
                if (!projected && angle > gate) return null;
                terms.put("bearingContinuity", Math.min(1, angle / gate));
            }
            if (projected && track.radarOffsetU != null && track.radarOffsetV != null) {
                double x = (cluster.u() - track.filter.centerX() - track.radarOffsetU)
                        / Math.sqrt(track.filter.covarianceX() + config.kalmanR + 64);
                double y = (cluster.v() - track.filter.centerY() - track.radarOffsetV)
                        / Math.sqrt(track.filter.covarianceY() + config.kalmanR + 64);
                if (projectionResidual(track, cluster) > config.radarProjectionGatePx) return null;
                terms.put("projectionMahalanobis", Math.min(1, Math.hypot(x, y) / 4));
            }
            var rate = calibratedRate(cluster);
            var ratePrediction = track.filter.radialVelocity();
            if (rate != null && ratePrediction != null)
                terms.put("radialVelocity", Math.min(1, Math.abs(rate - ratePrediction) / MAX_RADIAL_SPEED));
        }
        if (cluster.quality() != null) terms.put("clusterQuality", 1 - cluster.quality());
        if (cluster.backgroundProbability() != null) terms.put("persistentBackground", cluster.backgroundProbability());
        terms.put("timeOffset", Math.min(1, Math.abs(time - cluster.radarSweepTimeUs()) / (double) Math.max(1, config.pairingWindowUs)));
        double numerator = 0, denominator = 0;
        for (var term : terms.entrySet()) {
            double weight = switch (term.getKey()) {
                case "rangeMahalanobis" -> 4;
                case "visionRadarProjection", "projectionMahalanobis" -> 2;
                case "bearingContinuity", "radialVelocity" -> 1;
                default -> 0.35;
            };
            numerator += weight * term.getValue();
            denominator += weight;
        }
        if (continuity != null) {
            terms.put("visionPrediction", continuity);
            numerator += continuity * 0.75;
            denominator += 0.75;
        }
        // Established range evidence takes priority over geometric births when a cluster is contested.
        double uncertaintyPenalty = hasRadarHistory ? 0 : 0.14;
        if (uncertaintyPenalty > 0) terms.put("noRangeHistoryPenalty", uncertaintyPenalty);
        return new JointScore(numerator / denominator + uncertaintyPenalty, terms);
    }

    private Double calibratedRate(RadarBoxClusterer.Cluster cluster) {
        var rate = cluster.compVelocityMps();
        return config.calibratedCompensatedRadialVelocity && rate != null && Double.isFinite(rate) ? rate : null;
    }

    private double visualCost(Track track, DetectionBox box) {
        if (!sameClass(track, box)) return Double.POSITIVE_INFINITY;
        var predicted = track.predictedBox();
        double distance = centerDistance(predicted, box);
        double overlap = iou(predicted, box);
        double x = (centerX(box) - track.filter.centerX()) / Math.sqrt(track.filter.covarianceX() + config.kalmanR + 64);
        double y = (centerY(box) - track.filter.centerY()) / Math.sqrt(track.filter.covarianceY() + config.kalmanR + 64);
        double sigma = Math.hypot(x, y);
        boolean shortOverlappingCoast = track.missed > 0 && timeWithin(track.lastDetectionUs,
                latestFrameTimeUs, Math.max(config.trackletCoastUs, 250_000)) && overlap >= .35;
        if (distance > config.centerGatePx && !shortOverlappingCoast || sigma > 8 && overlap < 0.15)
            return Double.POSITIVE_INFINITY;
        return 0.55 * (1 - overlap) + 0.45 * Math.min(1, sigma / 8);
    }

    private Observation selectRadar(Track track, Observation observation) {

        var selected = observation.cluster();

        if (selected == null || !selected.valid(config)) return observation;

        double dt = track.lastRadarSweepTime == null ? 0

                : Math.max(0, (selected.radarSweepTimeUs() - track.lastRadarSweepTime) / 1_000_000.0);

        double rate = track.filter.radialVelocity() == null ? 0 : track.filter.radialVelocity();

        double prediction = track.lastRangeM == null ? selected.rangeM() : track.lastRangeM + rate * Math.min(dt, 1.0);

        double gate = Math.min(MAX_RANGE_JUMP_M, 3.0 + MAX_RADIAL_SPEED * dt);

        if (config.clusterPolicy == FusionConfig.ClusterPolicy.KINEMATIC_CONSISTENT && track.lastRangeM != null) {

            double bestScore = Double.POSITIVE_INFINITY;

            for (var candidate : observation.candidates()) {

                double error = Math.abs(candidate.rangeM() - prediction);

                double projection = projectionResidual(track, candidate);

                if (error > gate || rangeJump(track, candidate, dt, prediction)

                        || projection > config.radarProjectionGatePx) continue;

                Double speed = radialSpeed(candidate);

                double velocityCost = speed == null ? 0.10 : 0.20 * Math.min(1, Math.abs(speed - rate) / MAX_RADIAL_SPEED);

                double densityBonus = 0.10 * Math.min(1, candidate.pointCount() / (4.0 * (0.5 + candidate.widthM())));

                double score = error / gate + velocityCost - densityBonus

                        + 0.20 * Math.min(2, projection / config.radarProjectionGatePx);

                if (score < bestScore) {

                    selected = candidate;

                    bestScore = score;

                }

            }

        }

        String conflict = rangeJump(track, selected, dt, prediction) ? "range_jump_conflict"

                : projectionResidual(track, selected) > config.radarProjectionGatePx ? "projection_conflict" : null;

        double rangePenalty = track.lastRangeM == null ? 0 : Math.min(1, Math.abs(selected.rangeM() - prediction) / gate);

        return new Observation(observation.box(), selected, observation.candidates(), conflict, rangePenalty);

    }

    private boolean rangeJump(Track track, RadarBoxClusterer.Cluster cluster, double dt, double prediction) {

        if (track.lastRangeM == null) return false;

        double displacement = Math.abs(cluster.rangeM() - track.lastRangeM);

        if (displacement <= MAX_RANGE_JUMP_M) return false;

        Double speed = radialSpeed(cluster);

        // Do not let the rejected surface become trusted just because the last good sweep ages out.

        return Math.abs(cluster.rangeM() - prediction) > MAX_RANGE_JUMP_M

                || displacement > MAX_RADIAL_SPEED * dt || speed != null && Math.abs(speed) < 0.5;

    }

    private static Double radialSpeed(RadarBoxClusterer.Cluster cluster) {

        return cluster.compVelocityMps() != null ? cluster.compVelocityMps() : cluster.dopplerMps();

    }

    /** A compact return can lose absolute IoU while the layout of separate observed targets stays stable. */
    private boolean recoverCommonImageMotion(List<Track> tracks, Observation[][] pairs, double[][] costs,
                                             CompetitionAssignment.Result prior, long time) {
        boolean changed = false;
        for (int row = 0; row < tracks.size(); row++) {
            Track current = tracks.get(row);
            if (prior.matches()[row] >= 0 || !recentMotionTrack(current, time)) continue;
            for (int col = 0; col < pairs[row].length; col++) {
                if (Double.isFinite(costs[row][col]) || prior.ambiguousDetections()[col]) continue;
                var next = pairs[row][col].box();
                if (!sameClass(current, next) || !compatibleExtent(current.lastBox, next)) continue;
                for (int anchorRow = 0; anchorRow < tracks.size(); anchorRow++) {
                    int anchorCol = prior.matches()[anchorRow];
                    Track anchor = tracks.get(anchorRow);
                    if (anchorCol < 0 || anchorCol == col || !recentMotionTrack(anchor, time)
                            || anchor.lastDetectionUs != current.lastDetectionUs
                            || anchor.previousDetectionUs == null || !anchor.previousDetectionUs.equals(current.previousDetectionUs)) continue;
                    var reference = pairs[anchorRow][anchorCol].box();
                    if (commonImageMotion(current, next, anchor, reference)) {
                        costs[row][col] = .62;
                        changed = true;
                        break;
                    }
                }
            }
        }
        return changed;
    }

    private boolean recentMotionTrack(Track track, long time) {
        return track.missed == 0 && track.previousBox != null && track.lastVisionUs != null
                && track.lastVisionUs == track.lastDetectionUs && time - track.lastVisionUs <= 100_000;
    }

    private boolean recoverShortOcclusion(List<Track> tracks, Observation[][] pairs, double[][] costs,
                                          CompetitionAssignment.Result assigned, long time) {
        if (tracks.size() != 1 || pairs[0].length != 1 || assigned.matches()[0] >= 0) return false;
        var track = tracks.get(0);
        var observation = pairs[0][0];
        var box = observation.box();
        long gapUs = time - track.lastDetectionUs;
        if (track.missed == 0 || phase(track) != TrackPhase.CONFIRMED || track.previousBox == null
                || gapUs > 740_000 || !sameClass(track, box) || config.maxCoastFrames != FusionConfig.DEFAULT_MAX_COAST_FRAMES)
            return false;
        var competing = relinkCandidates(new Observation(box, null, List.of(), null, 0), time, Set.of(track.id), null);
        if (!competing.isEmpty()) return false;
        var radar = observation.cluster();
        boolean confirmedRadar = radar != null && radar.valid(config) && observation.conflict() == null
                && track.lastRadarSweepTime != null && time - track.lastRadarSweepTime <= config.radarFreshUs
                && radarInnovation(track, radar);
        double areaRatio = boxArea(box) / boxArea(track.lastBox);
        double shift = Math.min(centerDistance(track.predictedBox(), box), centerDistance(track.lastBox, box));
        boolean imageAnchor = iou(track.predictedBox(), box) >= .48 || iou(track.lastBox, box) >= .55;
        if (confirmedRadar && areaRatio >= .13 && areaRatio <= 8 && shift <= 88
                || imageAnchor && areaRatio >= .42 && areaRatio <= 2.4 && shift <= 45
                || panningRadarAnchor(track, box, observation, time, areaRatio)) {
            costs[0][0] = .65;
            return true;
        }
        return false;
    }

    private boolean panningRadarAnchor(Track track, DetectionBox box, Observation observation, long time,
                                       double areaRatio) {
        var radar = observation.cluster();
        if (currentEgoConfidence <= 0 || radar == null || !radar.valid(config) || observation.conflict() != null
                || radar.u() == null || radar.v() == null || track.lastRangeM == null || track.lastRadarSweepTime == null
                || Math.abs(time - radar.radarSweepTimeUs()) > config.pairingWindowUs
                || time - track.lastRadarSweepTime > config.radarFreshUs || areaRatio < .13 || areaRatio > 8)
            return false;
        var lastEgo = ImageMotion.egoOffsetAt(track.imageSamples, track.lastDetectionUs);
        double dx = cumulativeEgoOffsetX - lastEgo[0], dy = cumulativeEgoOffsetY - lastEgo[1];
        if (Math.abs(dx) < 55 || Math.abs(dx) < 2 * Math.abs(dy)) return false;
        double along = centerX(box) - centerX(track.lastBox) - dx;
        double across = centerY(box) - centerY(track.lastBox) - dy;
        double rangeSeconds = Math.max(0, (radar.radarSweepTimeUs() - track.lastRadarSweepTime) / 1_000_000.0);
        return Math.abs(along) <= Math.min(125, Math.max(75, 1.6 * track.filter.width()))
                && Math.abs(across) <= Math.max(28, .85 * track.filter.height())
                && Math.abs(radar.rangeM() - track.lastRangeM) <= 3.2 + 2 * rangeSeconds
                && Math.hypot(radar.u() - centerX(box), radar.v() - centerY(box))
                        <= Math.max(24, .65 * Math.max(box.x2() - box.x1(), box.y2() - box.y1()));
    }

    private static boolean compatibleExtent(DetectionBox previous, DetectionBox next) {
        double dw = Math.log((next.x2() - next.x1()) / (previous.x2() - previous.x1()));
        double dh = Math.log((next.y2() - next.y1()) / (previous.y2() - previous.y1()));
        return Math.abs(dw) + Math.abs(dh) <= .26;
    }

    private static boolean commonImageMotion(Track track, DetectionBox box, Track anchor, DetectionBox reference) {
        var old = track.lastBox;
        var prior = anchor.lastBox;
        if (!compatibleExtent(prior, reference) || iou(prior, reference) < .05
                || iou(old, prior) > 0 || iou(box, reference) > 0) return false;
        double du = centerX(reference) - centerX(prior), dv = centerY(reference) - centerY(prior);
        double dx = centerX(box) - centerX(old), dy = centerY(box) - centerY(old);
        double vx = centerX(prior) - centerX(anchor.previousBox), vy = centerY(prior) - centerY(anchor.previousBox);
        double ux = centerX(old) - centerX(track.previousBox), uy = centerY(old) - centerY(track.previousBox);
        if (Math.hypot(du, dv) < 15 || Math.hypot(du, dv) > 85 || du * vx + dv * vy <= 0
                || dx * ux + dy * uy <= 0 || Math.hypot(ux - vx, uy - vy) > 12
                || Math.hypot(du - vx, dv - vy) > 24) return false;
        return Math.hypot(dx - du, dy - dv) <= Math.min(12, .4 * (old.x2() - old.x1()));
    }

    private double continuityCost(Track track, Observation observation, long time, List<Observation> scene, double base,
                                 double measurementProjectionPenalty) {
        var next = observation.box();
        if (!sameClass(track, next) || discontinuousEarlyObservation(track, next, time, scene.size()))
            return Double.POSITIVE_INFINITY;
        long gap = time - track.lastDetectionUs;
        long cadenceUs = track.previousDetectionUs == null ? Math.max(1, frameCadenceUs)
                : track.lastDetectionUs - track.previousDetectionUs;
        long visualChainUs = Math.min(MAX_VISUAL_CHAIN_US, Math.max(95_000, cadenceUs * 3 / 2));
        var previous = track.lastBox;
        double overlap = iou(previous, next);
        boolean consecutiveEvidence = track.missed == 0 && track.lastVisionUs != null
                && track.lastVisionUs == track.lastDetectionUs && track.previousBox != null
                && gap <= Math.min(155_000, 4 * cadenceUs)
                && ImageMotion.irregularCadence(previous, track.previousBox, next, overlap);
        boolean direct = track.missed == 0 && (gap <= Math.max(visualChainUs, frameCadenceUs) || consecutiveEvidence);
        if (direct) visualChainUs = Math.max(Math.max(visualChainUs, frameCadenceUs), gap);
        boolean shortReconnect = time - lastSupport(track) <= coastDurationUs() && overlap >= .65;
        var radar = observation.cluster();
        if (direct && !config.usesJointRadarAssociation() && Double.isFinite(base)) {
            double recent = .58 * (1 - overlap) + .26 * Math.min(1, centerDistance(previous, next) / config.centerGatePx);
            return Math.min(base, recent + .18) + Math.min(.18, measurementProjectionPenalty);
        }
        if (shortReconnect && observation.conflict() == null)
            return .12 + .28 * (1 - overlap) + measurementProjectionPenalty;
        boolean radarBacked = track.lastRadarSweepTime != null && gap <= config.visionHoldMaxUs
                && radar != null && radar.valid(config) && trust(track, false, radar.radarSweepTimeUs())
                && observation.conflict() == null && overlap >= .65
                && (radarInnovation(track, radar) || overlap >= .90 && track.lastRangeM != null
                && Math.abs(radar.rangeM() - track.lastRangeM) <= config.clusterWidthM);
        boolean uninterruptedBoxes = track.missed == 0 && gap <= config.radarFreshUs && overlap >= .90;
        boolean radarBridge = track.lastRadarSweepTime != null && track.lastRadarSweepTime > track.lastDetectionUs
                && time - track.lastRadarSweepTime <= RADAR_BRIDGE_US;
        boolean measuredMotion = !direct && gap <= coastDurationUs() && track.missed > 0
                && ImageMotion.shortContinuation(track.imageSamples, next, time);
        boolean clippedReturn = !direct && track.missed > 0 && gap <= Math.min(coastDurationUs(), 350_000)
                && ImageMotion.shortEdgeReturn(track.imageSamples, next)
                && scene.stream().noneMatch(other -> other.box() != next && nearby(next, other.box()))
                && live.values().stream().noneMatch(other -> other != track && (nearby(next, other.predictedBox())
                || nearby(next, other.lastBox)));
        if (!boundedImage(track) && !radarBacked && !direct && !uninterruptedBoxes && !clippedReturn)
            return Double.POSITIVE_INFINITY;
        if (gap > visualChainUs && !radarBridge && !shortReconnect && !radarBacked && !uninterruptedBoxes && !measuredMotion && !clippedReturn)
            return Double.POSITIVE_INFINITY;

        double width = previous.x2() - previous.x1(), height = previous.y2() - previous.y1();
        double widthRatio = (next.x2() - next.x1()) / width;
        double heightRatio = (next.y2() - next.y1()) / height;
        double scaleChange = Math.abs(Math.log(widthRatio)) + Math.abs(Math.log(heightRatio));
        boolean clippedChain = direct && scaleChange > .55 && ImageMotion.edgeResize(previous, next);
        if (scaleChange > 2.1 && overlap < .35 && !clippedChain && !clippedReturn) return Double.POSITIVE_INFINITY;
        // Box centres move when a vessel changes visible extent. Account for this measurement error
        // separately from process uncertainty, and use a short baseline to recognise ego-motion.
        double noise = config.kalmanR / Math.max(.05, next.confidence()) + 144;
        double rx = noise + width * width * .012, ry = noise + height * height * .012;
        double sx = track.filter.covarianceX() + rx, sy = track.filter.covarianceY() + ry;
        double dx = centerX(next) - track.filter.centerX(), dy = centerY(next) - track.filter.centerY();
        double nis = dx * dx / sx + dy * dy / sy;
        if (gap <= visualChainUs && track.previousBox != null && cadenceUs > 0) {
            double ratio = Math.min(1.5, (double) gap / cadenceUs);
            double kx = centerX(next) - centerX(previous) - ratio * (centerX(previous) - centerX(track.previousBox));
            double ky = centerY(next) - centerY(previous) - ratio * (centerY(previous) - centerY(track.previousBox));
            nis = Math.min(nis, kx * kx / (sx + rx) + ky * ky / (sy + ry) + 1);
        }
        if (nis > IMAGE_NIS_LIMIT && !clippedChain && !measuredMotion && !clippedReturn && ((gap > visualChainUs && !radarBacked) || overlap < .45)) return Double.POSITIVE_INFINITY;
        if (gap > visualChainUs && !radarBacked && (observation.conflict() != null
                || !config.usesJointRadarAssociation() && observation.cluster() != null
                && observation.cluster().valid(config) && !radarInnovation(track, observation.cluster())))
            return Double.POSITIVE_INFINITY;
        if (clippedReturn) return .48 + .15 * (1 - overlap) + measurementProjectionPenalty;
        if (clippedChain) return .25 + .5 * (1 - overlap)
                + .10 * Math.min(1, nis / IMAGE_NIS_LIMIT) + measurementProjectionPenalty;
        if (!Double.isFinite(base)) {
            boolean measuredChain = direct && scaleChange < .30
                    && Math.abs(centerX(next) - centerX(previous)) <= Math.max(8, .85 * width)
                    && Math.abs(centerY(next) - centerY(previous)) <= Math.max(5, .60 * height)
                    && nis <= 4;
            boolean measuredTranslation = direct && scaleChange < .30 && nis <= 4
                    && "projection_conflict".equals(observation.conflict())
                    && isolatedMeasuredTranslation(track, next, scene, time, cadenceUs);
            if (Math.max(overlap, iou(track.predictedBox(), next)) < .35
                    && !measuredMotion && !measuredChain && !measuredTranslation)
                return Double.POSITIVE_INFINITY;
            base = .60 * (1 - overlap) + .15;
        }
        double scalePenalty = .035 * Math.log(sx * sy / (rx * ry));
        double image = Math.min(base, .52 * (1 - overlap) + .16 * Math.min(1, nis / IMAGE_NIS_LIMIT));
        // Exact repeated geometry is a measured anchor on an uninterrupted edge, even when a
        // second, changed extent overlaps it. Ties still go through the global exclusion check.
        if (direct && overlap == 1 && centerDistance(track.predictedBox(), next) <= 2) return measurementProjectionPenalty;
        if (measuredMotion) return image + measurementProjectionPenalty + .24 * scaleChange + scalePenalty + .20;
        return image + measurementProjectionPenalty + (direct && overlap > .85 ? .06 : 0)
                + .12 * Math.min(1, nis / IMAGE_NIS_LIMIT) + .24 * scaleChange + scalePenalty
                + (gap > visualChainUs ? .20 : .10 * Math.max(0, (double) gap / Math.max(1, cadenceUs) - 1));
    }

    private double measurementProjectionPenalty(Track track, Observation observation) {
        var cluster = observation.cluster();
        var box = observation.box();
        if (observation.conflict() != null || cluster == null || !cluster.valid(config)
                || cluster.u() == null || cluster.v() == null
                || track.radarOffsetU == null || track.radarOffsetV == null) return 0;
        double tolerance = Math.max(12, Math.min(box.x2() - box.x1(), box.y2() - box.y1()) * .25);
        double residual = Math.hypot(cluster.u() - centerX(box) - track.radarOffsetU,
                cluster.v() - centerY(box) - track.radarOffsetV);
        return config.radarBoxProjectionWeight * Math.min(2, residual / tolerance);
    }

    /** An unbroken image lane can outpace the filtered footprint without validating a disputed radar return. */
    private boolean isolatedMeasuredTranslation(Track track, DetectionBox next, List<Observation> scene,
                                                 long time, long cadenceUs) {
        if (phase(track) != TrackPhase.CONFIRMED || !recentMotionTrack(track, time) || cadenceUs <= 0
                || time - track.lastDetectionUs > cadenceUs * 3 / 2) return false;
        var last = track.lastBox;
        double ratio = (double) (time - track.lastDetectionUs) / cadenceUs;
        double dx = ratio * (centerX(last) - centerX(track.previousBox));
        double dy = ratio * (centerY(last) - centerY(track.previousBox));
        var projection = new DetectionBox(last.x1() + dx, last.y1() + dy, last.x2() + dx, last.y2() + dy,
                last.confidence(), last.classId(), last.className());
        if (iou(projection, next) < .65 || dx * (centerX(next) - centerX(last))
                + dy * (centerY(next) - centerY(last)) <= 0) return false;
        return scene.stream().noneMatch(other -> other.box() != next
                    && (nearby(projection, other.box()) || nearby(next, other.box())))
                && live.values().stream().noneMatch(other -> other != track
                    && (nearby(projection, other.lastBox) || nearby(next, other.predictedBox())));
    }

    private static boolean nearby(DetectionBox a, DetectionBox b) {
        double width = Math.max(a.x2() - a.x1(), b.x2() - b.x1());
        double height = Math.max(a.y2() - a.y1(), b.y2() - b.y1());
        return Math.abs(centerX(a) - centerX(b)) <= width + 12 && Math.abs(centerY(a) - centerY(b)) <= height + 12;
    }

    private boolean discontinuousEarlyObservation(Track track, DetectionBox next, long time, int detections) {
        if (detections < 2 || measuredVisualFrames(track) >= 2 * config.admissionMinObservations
                || !weakBoundary(track.lastBox, next)
                || currentEgoConfidence <= 0 || currentEgoConfidence < config.cameraMotionMinConfidence
                || time - track.lastDetectionUs > Math.max(90_000, 2 * frameCadenceUs)) return false;
        var previous = track.lastBox;
        var origin = ImageMotion.egoOffsetAt(track.imageSamples, track.lastDetectionUs);
        double dx = cumulativeEgoOffsetX - origin[0], dy = cumulativeEgoOffsetY - origin[1];
        var predicted = new DetectionBox(previous.x1() + dx, previous.y1() + dy, previous.x2() + dx,
                previous.y2() + dy, previous.confidence(), previous.classId(), previous.className());
        double width = Math.max(previous.x2() - previous.x1(), next.x2() - next.x1());
        double height = Math.max(previous.y2() - previous.y1(), next.y2() - next.y1());
        return iou(predicted, next) < .25 && (Math.abs(centerX(next) - centerX(predicted)) > Math.max(40, .60 * width)
                || Math.abs(centerY(next) - centerY(predicted)) > Math.max(24, .75 * height));
    }

    private boolean weakBoundary(DetectionBox first, DetectionBox second) {
        return Math.min(first.confidence(), second.confidence()) < Math.min(.75, 2 * config.detectionConfidence);
    }

    private boolean boundedImage(Track track) {
        double std = Math.sqrt(Math.max(track.filter.covarianceX(), track.filter.covarianceY()));
        return std <= Math.max(35, Math.min(config.centerGatePx, 1.5 * track.filter.width()))
                && track.filter.centerX() >= -track.filter.width()
                && track.filter.centerX() <= imageWidthPx + track.filter.width()
                && track.filter.centerY() >= -track.filter.height()
                && track.filter.centerY() <= imageHeightPx + track.filter.height();
    }

    private long coastDurationUs() {
        if (config.maxCoastFrames == FusionConfig.DEFAULT_MAX_COAST_FRAMES) return config.trackletCoastUs;
        long nominalCadence = frameCadenceUs == 0 ? 41_667 : frameCadenceUs;
        return Math.min(config.visionHoldMaxUs, nominalCadence * config.maxCoastFrames);
    }

    private long lastSupport(Track track) {
        return Math.max(track.lastDetectionUs, track.lastRadarSweepTime == null ? track.lastDetectionUs : track.lastRadarSweepTime);
    }

    private void retire(Track track, long time, Outputs outputs) throws Exception {
        closeHypothesis(track, time, outputs);
        live.remove(track.id);
        retired.put(track.id, track);
        retireIdentity(track.id);
        sleepEntity(track, time, outputs);
    }

    private Map<String, Long> evaluateRelink(Track track, Observation observation, List<Observation> observations,
                                              long time, boolean includeUnbound, Outputs outputs) throws Exception {
        var candidates = relinkCandidates(observation, time, Set.of(track.id), track.id);
        var proposals = new LinkedHashMap<String, RelinkCandidate>();
        candidates.forEach((id, version) -> {
            var prior = track.candidates.get(id);
            proposals.put(id, prior != null && prior.version() == version
                    ? prior : new RelinkCandidate(id, version, time));
        });
        track.candidates.clear();
        track.candidates.putAll(proposals);
        track.ambiguousRelink = candidates.size() > 1;
        track.dormantCandidate = track.ambiguousRelink || candidates.isEmpty()
                ? null : candidates.keySet().iterator().next();
        audit(outputs, time, "RELINK_TRIGGER", candidates.isEmpty() ? "NOT_TRIGGERED"
                        : track.ambiguousRelink ? "DIAGNOSTIC_ONLY" : "TRIGGERED",
                candidates.isEmpty() ? "no_candidate_in_dynamic_gate" : track.ambiguousRelink
                        ? "ambiguous_candidates" : "unique_candidate_in_dynamic_gate",
                null, track.id, null, List.copyOf(candidates.keySet()), Map.of(), Map.of());
        return candidates;
    }

    private Map<String, Long> relinkCandidates(Observation observation, long time, Set<String> assignedTracks,
                                                String queryTrackId) {
        var byEntity = new LinkedHashMap<String, Track>();
        for (Track old : retired.values()) addCandidate(byEntity, old, observation, time, assignedTracks, queryTrackId);
        for (Track old : live.values()) addCandidate(byEntity, old, observation, time, assignedTracks, queryTrackId);
        var ranked = byEntity.values().stream().sorted(Comparator
                .comparing((Track old) -> measuredVisualFrames(old) < 3)
                .thenComparingDouble(old -> relinkDistanceScore(old, observation.box()))
                .thenComparing(old -> old.id)).limit(4).toList();
        var result = new LinkedHashMap<String, Long>();
        for (Track old : ranked) result.put(old.id, old.revision);
        return result;
    }

    private void addCandidate(Map<String, Track> byEntity, Track old, Observation observation, long time,
                              Set<String> assignedTracks, String queryTrackId) {
        if (old.id.equals(queryTrackId) || time <= old.lastDetectionUs
                || !physicallyPlausible(old, observation, time)) return;
        String entity = entities.resolve(old.id);
        if (entity == null || assignedTracks.stream().map(entities::resolve).anyMatch(entity::equals)) return;
        long expiry = memoryExpiresAt(old);
        if (time >= expiry) return;
        Track previous = byEntity.get(entity);
        if (previous == null || measuredVisualFrames(old) >= 3 && measuredVisualFrames(previous) < 3
                || (measuredVisualFrames(old) >= 3) == (measuredVisualFrames(previous) >= 3)
                && relinkDistanceScore(old, observation.box())
                < relinkDistanceScore(previous, observation.box())) byEntity.put(entity, old);
    }

    private double relinkDistanceScore(Track old, DetectionBox box) {
        double distance = centerDistance(old.predictedBox(), box);
        double uncertainty = Math.sqrt(Math.max(old.filter.covarianceX(), old.filter.covarianceY()));
        return distance / Math.max(60, 3 * uncertainty + 80);
    }

    private long memoryExpiresAt(Track track) {
        track.edgeExitScore = Math.max(track.edgeExitScore, edgeExitScore(track));
        if (track.lastRadarSweepTime != null) {
            double age = Math.max(0, (latestFrameTimeUs - track.lastRadarSweepTime) / 1_000_000.0);
            track.radarContinuityScore = Math.max(track.radarContinuityScore, Math.exp(-age / 1.25));
        }
        track.formationScore = Math.max(track.formationScore, formationScore(track));
        String entity = entities.resolve(track.id);
        if (entity != null && dormant.contains(entity)) return dormant.expiresAt(entity);
        long lost = lastSupport(track);
        long horizon = Math.min(config.maxOcclusionGapUs, config.relinkMemoryUs(track.edgeExitScore,
                track.egoMotionScore, track.radarContinuityScore, track.formationScore));
        return lost > Long.MAX_VALUE - horizon ? Long.MAX_VALUE : lost + horizon;
    }

    private double edgeExitScore(Track track) {
        DetectionBox box = track.lastBox;
        double margin = Math.min(Math.min(box.x1(), imageWidthPx - box.x2()),
                Math.min(box.y1(), imageHeightPx - box.y2()));
        double band = Math.max(24, Math.min(imageWidthPx, imageHeightPx) * .06);
        double score = Math.max(0, Math.min(1, 1 - margin / band));
        if (track.previousBox != null && ImageMotion.edgeResize(track.previousBox, box)) score = Math.max(score, .8);
        return score;
    }

    private double formationScore(Track track) {
        return live.values().stream().filter(other -> other != track && phase(other) == TrackPhase.CONFIRMED
                && timeWithin(lastSupport(other), lastSupport(track), 500_000)
                && nearby(track.lastBox, other.lastBox)
                && Math.hypot(track.filter.velocityX() - other.filter.velocityX(),
                track.filter.velocityY() - other.filter.velocityY()) < 75).findAny().isPresent() ? 1 : 0;
    }

    private static boolean timeWithin(long first, long second, long toleranceUs) {
        return Math.abs(first - second) <= toleranceUs;
    }

    private void recordFrameCannotLinks(List<FrameTracks.Observation> rows, long time) {
        for (int i = 0; i < rows.size(); i++) for (int j = i + 1; j < rows.size(); j++) {
            var first = rows.get(i);
            var second = rows.get(j);
            var a = first.snapshot().measuredBox();
            var b = second.snapshot().measuredBox();
            boolean separateVision = a != null && b != null && a.box().confidence() >= .60
                    && b.box().confidence() >= .60 && iou(a.box(), b.box()) == 0;
            var ar = first.cluster();
            var br = second.cluster();
            boolean separateRadar = ar != null && br != null && "valid".equals(first.radarStatus())
                    && "valid".equals(second.radarStatus()) && ar.radarSweepTimeUs() == br.radarSweepTimeUs()
                    && !sharesReturn(ar, br)
                    && (Math.abs(ar.rangeM() - br.rangeM()) > Math.max(config.clusterWidthM, ar.widthM() + br.widthM())
                        || separateRadarProjection(ar, br));
            if (!separateVision && !separateRadar) continue;
            entities.recordCannotLink(first.track().targetId(), second.track().targetId(), time,
                    separateRadar ? "same_frame_independent_radar_clusters" : "same_frame_visual_coexistence");
        }
    }

    private static boolean separateRadarProjection(RadarBoxClusterer.Cluster first, RadarBoxClusterer.Cluster second) {
        return first.u() != null && first.v() != null && second.u() != null && second.v() != null
                && Math.hypot(first.u() - second.u(), first.v() - second.v()) > 40
                && Math.abs(first.bearingDeg() - second.bearingDeg()) >= 2;
    }

    private void closeHypothesis(Track track, long time, Outputs outputs) throws Exception {
        var h = track.hypothesis;
        if (h == null || h.terminal()) return;
        if (!h.expire(time)) {
            // Retirement changes display state, while a submitted decision still owns its evidence lease.
            if (track.lastRelinkReviewEpoch == h.candidateGraphEpoch && entities.resolve(track.id) != null) return;
            h.state = RelinkHypothesis.State.INVALIDATED;
        }
        auditHypothesis(track, time, "tracklet_retired", outputs);
    }

    private void advanceHypotheses(long time, Long sweepTime, Outputs outputs) throws Exception {
        for (Track track : List.copyOf(live.values())) {
            var h = track.hypothesis;
            if (h != null && h.expire(time)) auditHypothesis(track, time, "hard_deadline", outputs);
            if (h != null && h.terminal()) {
                if (track.pendingRiskAlias && h.state != RelinkHypothesis.State.COMMITTED) {
                    track.pendingRiskAlias = false;
                    var episode = machine(track, false);
                    if (episode != null && episode.active()) {
                        track.revision++;
                        publishRiskOpen(track, episode, time, latestArrivalUs, "IDENTITY_ALIAS", outputs);
                    }
                }
                continue;
            }
            if (track.lastDetectionUs != time) {
                if (h != null && time - track.lastDetectionUs > RADAR_BRIDGE_US && h.interrupt())
                    auditHypothesis(track, time, "observation_chain_interrupted", outputs);
                continue;
            }
            if (h == null && !track.competitionAtBirth && retired.isEmpty() && track.candidates.isEmpty()) continue;
            var current = new Observation(track.birthBox, null, List.of(), null, 0);
            var candidates = new TreeMap<String, Track>();
            long bornAt = entities.tracklet(track.id).firstUs();
            for (Track old : retired.values()) if (entities.resolve(old.id) != null
                    && old.lastDetectionUs < bornAt && physicallyPlausible(old, current, bornAt)) {
                candidates.put(old.id, old);
                track.candidates.putIfAbsent(old.id, new RelinkCandidate(old.id, old.revision, bornAt));
            }
            for (String id : track.candidates.keySet()) {
                var old = retired.get(id);
                if (old == null) continue;
                long retainUntil = h == null ? memoryExpiresAt(old) : h.reviewUntil;
                if (entities.resolve(old.id) != null && time < retainUntil && bornAt < memoryExpiresAt(old)
                        && old.lastDetectionUs < bornAt) candidates.put(id, old);
            }
            // An active coast is admissible as a read-only witness when its last measured image
            // predates the return. It can only be absorbed after losing observation ownership.
            for (String id : track.candidates.keySet()) {
                var old = live.get(id);
                if (old != null && old != track && old.lastDetectionUs < bornAt && old.missed > 0
                        && bornAt - old.lastDetectionUs <= 900_000
                        && entities.resolve(old.id) != null && bornAt < memoryExpiresAt(old))
                    candidates.put(id, old);
            }
            // Retain an anchored candidate while the reconstructed segment moves out of its birth gate.
            if (h != null) for (String id : h.candidates) {
                var old = retired.get(id);
                if (old != null && entities.resolve(old.id) != null && hasRadarBridge(old, track)) candidates.put(id, old);
            }
            String root = entities.resolve(track.id);
            if (root != null) candidates.values().removeIf(old -> !entities.canMerge(root, entities.resolve(old.id)));
            var representatives = new LinkedHashMap<String, Track>();
            for (var old : candidates.values()) representatives.merge(entities.resolve(old.id), old,
                    (first, next) -> {
                        boolean firstStable = measuredVisualFrames(first) >= 3;
                        boolean nextStable = measuredVisualFrames(next) >= 3;
                        if (firstStable != nextStable) return firstStable ? first : next;
                        return first.lastDetectionUs >= next.lastDetectionUs ? first : next;
                    });
            candidates.values().retainAll(representatives.values());
            if (candidates.values().stream().anyMatch(old -> measuredVisualFrames(old) >= 3))
                candidates.values().removeIf(old -> measuredVisualFrames(old) < 3);
            if (h == null && candidates.isEmpty() && !track.competitionAtBirth) continue;
            if (h == null) {
                long deadline = bornAt + config.relinkHardCapUs;
                long reviewDeadline = deadline > Long.MAX_VALUE - config.relinkReviewLeaseUs
                        ? Long.MAX_VALUE : deadline + config.relinkReviewLeaseUs;
                track.hypothesis = h = new RelinkHypothesis(
                        entities.fragment(track.id).trackletId() + "/hypothesis", deadline, reviewDeadline);
                auditHypothesis(track, time, "candidate_window_opened", outputs);
                if (h.expire(time)) {
                    auditHypothesis(track, time, "inherited_deadline", outputs);
                    continue;
                }
            }
            var topology = new TreeMap<String, Long>();
            for (var old : candidates.values()) {
                var entity = entities.resolve(old.id);
                if (entity != null) topology.put(entity, entities.version(entity));
            }
            boolean competing = topology.size() > 1 || live.values().stream().anyMatch(other -> other != track
                    && (iou(track.predictedBox(), other.predictedBox()) >= .25
                    || candidates.values().stream().anyMatch(old -> competesForRelink(old, track, other, time, sweepTime))));
            boolean opened = h.state == RelinkHypothesis.State.OPEN;
            boolean changed = h.updateGraph(List.copyOf(candidates.keySet()),
                    competing || opened && track.competitionAtBirth, topology);
            track.ambiguousRelink = competing || h.candidates.size() > 1;
            if (opened || changed) {
                auditHypothesis(track, time, changed ? "candidate_graph_changed" : "observe", outputs);
            }
            int measuredSamples = track.age - track.missed;
            boolean freshEvidence = track.relinkSamplesSubmitted < 3 && track.lastRelinkReviewUs != Long.MIN_VALUE
                    && time - track.lastRelinkReviewUs >= 600_000 && measuredSamples >= 5;
            if (phase(track) == TrackPhase.CONFIRMED && time < h.validUntil && !h.candidates.isEmpty()
                    && (track.lastRelinkReviewEpoch != h.candidateGraphEpoch || freshEvidence)) {
                submitRelinkReview(track, time, sweepTime, "candidate_graph", outputs);
            }
            if (competing || h.candidates.size() != 1) continue;
            Track old = candidates.firstEntry().getValue();
            boolean radarBridge = hasRadarBridge(old, track);
            long visualGap = bornAt - old.lastDetectionUs;
            boolean noNearbyLiveCompetitor = live.values().stream().noneMatch(other -> other != track
                    && (nearby(track.lastBox, other.predictedBox()) || nearby(track.birthBox, other.lastBox)));
            boolean visionBridge = !h.hadCompetition && !h.competing() && visualGap <= 900_000
                    && phase(old) == TrackPhase.RETIRED && ImageMotion.bridge(old.imageSamples, track.imageSamples,
                    track.birthBox, bornAt) && noNearbyLiveCompetitor;
            boolean localVisualBridge = h.hasLocalVisualSupport(old.id) && !h.competing()
                    && visualGap <= config.maxOcclusionGapUs && phase(old) == TrackPhase.RETIRED
                    && noNearbyLiveCompetitor;
            if (!radarBridge && !visionBridge && !localVisualBridge) continue;
            if ((visionBridge || localVisualBridge) && contradictoryBridgeRadar(old, track)) {
                if (!radarBridge) {
                    h.state = RelinkHypothesis.State.REJECTED;
                    auditHypothesis(track, time, "visual_bridge_radar_contradiction", outputs);
                    continue;
                }
                visionBridge = false;
                localVisualBridge = false;
            }
            if (h.hadCompetition && Objects.equals(sweepTime, track.lastRadarSweepTime) && sweepTime != null) {
                var witness = crossingWitness(track, old, time, sweepTime);
                if (witness != null) h.distinguish(witness);
            }
            if (track.lastRadarSweepTime != null && track.lastRadarSweepTime.equals(sweepTime)
                    && track.rangeRate != null && old.rangeRate != null && Math.abs(track.rangeRate - old.rangeRate) > 4.0) {
                h.state = RelinkHypothesis.State.REJECTED;
                auditHypothesis(track, time, "radial_velocity_contradiction", outputs);
                continue;
            }
            h.record(time, track.lastVisionUs, Objects.equals(sweepTime, track.lastRadarSweepTime) ? sweepTime : null);
        }
    }

    private boolean competesForRelink(Track old, Track target, Track other, long time, Long sweepTime) {
        if (Objects.equals(entities.resolve(old.id), entities.resolve(other.id))) return true;
        if (other.lastDetectionUs != time || radarDiscriminates(old, target, other, sweepTime)) return false;
        if (!nearby(target.lastBox, other.lastBox)) return false;
        double distance = centerDistance(old.predictedBox(), other.lastBox);
        double targetDistance = centerDistance(old.predictedBox(), target.lastBox);
        return distance <= targetDistance * 1.15 + 12
                && physicallyPlausible(old, new Observation(other.lastBox, null, List.of(), null, 0), time);
    }

    boolean acceptLocalVisualEvidence(String target, String candidate, String hypothesisId, long generation, long epoch,
                                      long deadline, long time, Map<String, Long> entityVersions,
                                      Map<String, Long> trackVersions, double score, double spread, int pairs,
                                      Outputs outputs) throws Exception {
        if (score < .90 || spread > .10 || pairs < 2
                || !reviewStillCurrent(target, hypothesisId, generation, epoch, deadline, time,
                        entityVersions, trackVersions)) return false;
        var current = live.get(target);
        if (current == null || current.hypothesis == null || current.hypothesis.candidates.size() != 1
                || !current.hypothesis.candidates.get(0).equals(candidate) || current.hypothesis.competing()) return false;
        var old = retired.get(candidate);
        if (old == null || entities.resolve(old.id) == null) return false;
        long born = entities.tracklet(current.id).firstUs();
        if (!physicallyPlausible(old, new Observation(current.birthBox, null, List.of(), null, 0), born)
                && !hasRadarBridge(old, current)) return false;
        if (live.values().stream().anyMatch(other -> other != current
                && (nearby(current.birthBox, other.predictedBox()) || nearby(current.lastBox, other.predictedBox())))
                || contradictoryBridgeRadar(old, current)) return false;
        String ref = "local_multicue:" + candidate + ":" + target + ":" + generation + ":" + epoch
                + ":" + Double.toHexString(score) + ":" + Double.toHexString(spread) + ":" + pairs;
        if (!current.hypothesis.recordLocalVisualSupport(candidate, score, spread, pairs, ref, time)) return false;
        audit(outputs, time, "RELINK_EVIDENCE", "ACCEPTED", "local_visual_support_recorded",
                null, target, hypothesisId, List.of(candidate), entityVersions, Map.of());
        return true;
    }

    boolean hypothesisCommitted(String target) {
        var current = tracked(target);
        return current != null && current.hypothesis != null
                && current.hypothesis.state == RelinkHypothesis.State.COMMITTED;
    }

    long relinkEvidenceGeneration(String target) {
        var current = tracked(target);
        return current == null || current.hypothesis == null ? 0 : current.hypothesis.generation;
    }

    TrackState relinkTrackSnapshot(String target) {
        return snapshotAtRevision(tracked(target));
    }

    private void submitRelinkReview(Track track, long time, Long sweepTime, String reason, Outputs outputs)
            throws Exception {
        var h = track.hypothesis;
        String candidate = track.ambiguousRelink ? null : h.candidates.get(0);
        var prior = candidate == null ? null : tracked(candidate);
        outputs.relinkReview(windowed(track, time, AnomalyEvent.Type.OCCLUSION_RELINK,
                reason + "=" + h.candidates, sweepTime, prior == null ? null : candidate, track.revision,
                prior == null ? null : prior.revision, null, "PASSED", null));
        track.lastRelinkReviewEpoch = h.candidateGraphEpoch;
        track.lastRelinkReviewUs = time;
        track.relinkSamplesSubmitted++;
    }

    private boolean contradictoryBridgeRadar(Track old, Track current) {
        if (old.lastRadarSweepTime == null || current.firstRadarUs == null || current.firstRange == null) return false;
        var returnFragment = entities.tracklet(current.id);
        if (returnFragment == null || Math.abs(current.firstRadarUs - returnFragment.firstUs()) > config.radarFreshUs
                || Math.abs(old.lastRadarSweepTime - old.lastDetectionUs) > config.radarFreshUs) return false;
        double gap = (current.firstRadarUs - old.lastRadarSweepTime) / 1_000_000.0;
        if (gap <= 0) return true;
        // For uncalibrated Doppler, use the actual range anchors rather than
        // projecting a signed range rate through a multi-second image outage.
        if (!config.calibratedCompensatedRadialVelocity && old.lastRangeM != null && gap > 1.5) {
            double reach = Math.min(config.maxRangeUncertaintyM, Math.max(3, config.radarRangeErrorM * 4) + 2.6 * gap);
            return Math.abs(old.lastRangeM - current.firstRange) > reach;
        }
        Double expected = old.filter.rangeAt(current.firstRadarUs);
        Double variance = old.filter.rangeVarianceAt(current.firstRadarUs);
        double uncertainty = variance == null ? 0 : Math.min(6, 3 * Math.sqrt(variance + .64));
        double reach = config.calibratedCompensatedRadialVelocity
                ? Math.max(2, uncertainty) + .5 * config.maxRadialAccelerationMps2 * gap * gap
                : Math.max(3, uncertainty) + 3 * gap;
        return expected != null && Math.abs(expected - current.firstRange) > Math.min(MAX_RANGE_JUMP_M, reach)
                || config.calibratedCompensatedRadialVelocity && gap <= 1.5 && old.rangeRate != null && current.firstRate != null
                && Math.abs(old.rangeRate - current.firstRate) > 4;
    }

    private boolean edgeReturnContradiction(Track old, Track current, long born) {
        var exit = old.lastBox;
        var entry = current.birthBox;
        boolean left = exit.x1() <= 2 && entry.x1() <= 2;
        boolean right = exit.x2() >= imageWidthPx - 2 && entry.x2() >= imageWidthPx - 2;
        if (!left && !right) return false;
        double age = FusionConfig.relinkAgeWeight(born - old.lastDetectionUs);
        if (age <= 0) return false;
        var before = ImageMotion.egoOffsetAt(old.imageSamples, old.lastDetectionUs);
        var after = ImageMotion.egoOffsetAt(current.imageSamples, born);
        double raw = centerY(entry) - centerY(exit);
        double residual = Math.min(Math.abs(raw), Math.abs(raw - (after[1] - before[1])));
        double boxHeight = Math.max(exit.y2() - exit.y1(), entry.y2() - entry.y1());
        double limit = Math.max(imageHeightPx * .10, 2.1 * boxHeight);
        return residual * age > .85 * limit;
    }

    private String crossingWitness(Track track, Track predecessor, long time, long sweepTime) {
        for (Track other : live.values()) {
            if (other != track && other.lastDetectionUs == time && iou(other.lastBox, track.lastBox) < .10
                    && radarDiscriminates(predecessor, track, other, sweepTime))
                return "separated_radar:" + predecessor.id + ":" + other.id + ":" + sweepTime;
        }
        return null;
    }

    private boolean radarDiscriminates(Track predecessor, Track track, Track other, Long sweepTime) {
        if (sweepTime == null || !sweepTime.equals(track.lastRadarSweepTime) || !sweepTime.equals(other.lastRadarSweepTime)
                || track.lastRangeM == null || other.lastRangeM == null || track.rangeRate == null
                || predecessor.rangeRate == null || Math.abs(track.rangeRate - predecessor.rangeRate) > 2) return false;
        Double expected = predecessor.filter.rangeAt(sweepTime);
        Double variance = predecessor.filter.rangeVarianceAt(sweepTime);
        if (expected == null || variance == null || variance > 9) return false;
        double sigma = Math.sqrt(variance + 1);
        return Math.abs(track.lastRangeM - expected) <= 2 * sigma
                && Math.abs(other.lastRangeM - expected) > 3 * sigma
                && Math.abs(track.lastRangeM - other.lastRangeM) > config.clusterWidthM;
    }

    private boolean hasRadarBridge(Track old, Track current) {
        if (old.lastRadarSweepTime == null || current.firstRadarUs == null || current.firstRange == null
                || current.firstRadarUs <= old.lastRadarSweepTime) return false;
        long born = entities.tracklet(current.id).firstUs();
        boolean duringGap = old.lastRadarSweepTime > old.lastDetectionUs;
        long separation = current.firstRadarUs - old.lastRadarSweepTime;
        if (entities.tracklet(old.id).lastUs() >= born) return false;
        // Two separated clocks can still bracket a short image dropout. Require stronger
        // measured image continuity when neither sweep lands inside the gap.
        double overlap = iou(old.lastBox, current.birthBox);
        boolean dense = separation <= (duringGap ? RADAR_BRIDGE_US : config.trackletCoastUs + RADAR_BRIDGE_US);
        boolean imageBridge = !duringGap && born - old.lastDetectionUs <= config.trackletCoastUs + RADAR_BRIDGE_US
                && current.firstRadarUs - born <= RADAR_BRIDGE_US
                && separation <= config.radarFreshUs + RADAR_BRIDGE_US && overlap >= .70;
        boolean clippingBridge = !duringGap && born - old.lastDetectionUs <= config.trackletCoastUs + RADAR_BRIDGE_US
                && current.firstRadarUs - born <= config.trackletCoastUs + RADAR_BRIDGE_US
                && separation <= config.radarFreshUs + RADAR_BRIDGE_US && clippedAtSameBoundary(old, current.birthBox)
                && old.lastRangeM != null && Math.abs(old.lastRangeM - current.firstRange) <= config.radarRangeErrorM * 2
                && old.rangeRate != null && current.firstRate != null && Math.abs(old.rangeRate - current.firstRate) <= 2;
        if (!clippingBridge && ((!dense && !imageBridge) || !duringGap && overlap < .40)) return false;
        var center = old.filter.rangeAt(current.firstRadarUs);
        var variance = old.filter.rangeVarianceAt(current.firstRadarUs);
        if (center == null || variance == null || variance > (dense ? 4 : 9)) return false;
        double residual = center - current.firstRange;
        double shape = Math.abs(Math.log(old.filter.width() / current.filter.width()))
                + Math.abs(Math.log(old.filter.height() / current.filter.height()));
        return (clippingBridge || shape <= .80 && Math.abs(residual) <= 1.5)
                && residual * residual / (variance + .64) <= 3.84
                && (old.rangeRate == null || current.firstRate == null || Math.abs(old.rangeRate - current.firstRate) <= 2);
    }

    private static boolean clippedAtSameBoundary(Track old, DetectionBox entry) {
        if (old.previousBox == null) return false;
        var exit = old.lastBox;
        var prior = old.previousBox;
        double height = exit.y2() - exit.y1();
        double entryHeight = entry.y2() - entry.y1();
        if (entryHeight < .5 * height || entryHeight > 2 * height
                || Math.abs(centerY(exit) - centerY(entry)) > 1.5 * Math.max(height, entryHeight)
                || exit.x2() - exit.x1() >= .85 * (prior.x2() - prior.x1())) return false;
        double sameEdge = 2;
        boolean leavingLeft = centerX(exit) < centerX(prior) && Math.abs(exit.x1() - prior.x1()) <= sameEdge
                && Math.abs(exit.x1() - entry.x1()) <= sameEdge;
        boolean leavingRight = centerX(exit) > centerX(prior) && Math.abs(exit.x2() - prior.x2()) <= sameEdge
                && Math.abs(exit.x2() - entry.x2()) <= sameEdge;
        return leavingLeft || leavingRight;
    }

    private void auditHypothesis(Track track, long time, String reason, Outputs outputs) throws Exception {
        var h = track.hypothesis;
        audit(outputs, time, "RELINK_HYPOTHESIS", h.state.name(), reason, h.id + "/" + h.generation + "/" + h.candidateGraphEpoch,
                track.id, h.commandId, h.candidates, h.expectedVersions, Map.of());
    }

    private void sleepEntity(Track track, long time, Outputs outputs) throws Exception {
        String entity = entities.resolve(track.id);
        if (entity == null || live.values().stream().anyMatch(t -> entity.equals(entities.resolve(t.id)))) return;
        var filter = track.filter;
        track.edgeExitScore = Math.max(track.edgeExitScore, edgeExitScore(track));
        if (track.lastRadarSweepTime != null) {
            double radarAge = Math.max(0, (time - track.lastRadarSweepTime) / 1_000_000.0);
            track.radarContinuityScore = Math.max(track.radarContinuityScore, Math.exp(-radarAge / 1.25));
        }
        track.formationScore = Math.max(track.formationScore, formationScore(track));
        long lostUs = lastSupport(track);
        long expiresAt = memoryExpiresAt(track);
        var entry = new DormantEntityPool.Entry(entity, track.id, lostUs, track.lastDetectionUs,
                centerX(track.lastBox), (track.lastBox.y1() + track.lastBox.y2()) / 2, filter.velocityX(), filter.velocityY(),
                filter.covarianceX(), filter.covarianceY(), filter.width(), filter.height(),
                track.lastBox.confidence(), track.range, track.revision, null, track.edgeExitScore,
                track.egoMotionScore, track.radarContinuityScore, track.formationScore, expiresAt);
        audit(outputs, time, "DORMANT_POOL", "LOST", "last_live_fragment_retired", null,
                track.id, null, List.of(entity), Map.of(), Map.of());
        audit(outputs, time, "DORMANT_POOL", "DORMANT", "last_live_fragment_lost", null,
                track.id, null, List.of(entity), Map.of(), Map.of());
        var evicted = dormant.put(entry, expiresAt);
        if (evicted != null) audit(outputs, time, "DORMANT_POOL", "EXPIRED", "capacity_eviction", null,
                evicted.targetId(), null, List.of(evicted.entityId()), Map.of(), Map.of());
    }

    private void audit(Outputs outputs, long time, String stage, String outcome, String reason, String field,
                       String target, String revision, List<String> candidates, Map<String, Long> observed,
                       Map<String, Long> committed) throws Exception {
        var event = new DecisionAuditEvent(stage, outcome, reason, field, target, revision,
                candidates, observed, committed, config.policyVersion);
        outputs.update(new SlowSinkEvent("track_update", scenarioId, runId, target, time,
                Math.max(time, latestArrivalUs), null, null, null, 2, null, 0, null, null, null, event));
    }

    private void retireIdentity(String trackId) {
        entities.retire(trackId);
        changedDependencies.add(trackId);
        addDependency(changedDependencies, entities.resolve(trackId));
    }

    private List<DetectionBox> distinctBoxes(List<DetectionBox> boxes) {
        var unique = new ArrayList<DetectionBox>();
        boxes.stream().filter(box -> box.confidence() >= config.detectionConfidence && box.x2() > box.x1() && box.y2() > box.y1()
                        && Double.isFinite(box.x1()) && Double.isFinite(box.x2())
                        && Double.isFinite(box.y1()) && Double.isFinite(box.y2()))
                .sorted(java.util.Comparator.comparingDouble(DetectionBox::confidence).reversed()).forEach(box -> {
                    if (unique.stream().noneMatch(other -> box.classId() == other.classId() && iou(box, other) >= 0.98)) unique.add(box);
                });
        return unique;
    }

    private static boolean sharesReturn(RadarBoxClusterer.Cluster a, RadarBoxClusterer.Cluster b) {
        return a != null && b != null && (a.equals(b) || a.radarSweepTimeUs() == b.radarSweepTimeUs()
                && a.pointIndices().stream().anyMatch(b.pointIndices()::contains));
    }

    private Observation reserve(Observation observation, Set<RadarBoxClusterer.Cluster> bound) {
        var cluster = observation.cluster();
        if (cluster == null || !cluster.valid(config) || observation.conflict() != null) return observation;
        if (bound.stream().anyMatch(other -> sharesReturn(other, cluster)))
            return new Observation(observation.box(), cluster, observation.candidates(), "shared_radar_candidate", 0);
        bound.add(cluster);
        return observation;
    }

    private boolean radarInnovation(Track track, RadarBoxClusterer.Cluster cluster) {
        var range = track.filter.rangeAt(cluster.radarSweepTimeUs());
        var variance = track.filter.rangeVarianceAt(cluster.radarSweepTimeUs());
        if (range == null || variance == null || variance > 9) return false;
        double residual = cluster.rangeM() - range;
        double measurement = cluster.rangeVarianceM2() == null ? 1.0 : cluster.rangeVarianceM2();
        return residual * residual / (variance + measurement) <= 9.0;
    }

    private boolean independentAnchor(Track track, RadarBoxClusterer.Cluster cluster) {
        return live.values().stream().noneMatch(other -> other != track
                && iou(track.predictedBox(), other.predictedBox()) >= .35
                && (other.filter.rangeM() == null || radarInnovation(other, cluster)));
    }

    private boolean coastRadar(Track track, Observation observation) {
        return track.lastRadarSweepTime != null && observation.cluster() != null && observation.cluster().valid(config)
                && observation.conflict() == null && trust(track, false, observation.cluster().radarSweepTimeUs());
    }

    private boolean trust(Track track, boolean vision, long time) {
        var assessment = assessments.get(entities.resolve(track.id));
        if (assessment == null) return true;
        Trust trust = vision ? assessment.vision() : assessment.radar();
        return trust == null || time < trust.fromUs() || time >= trust.untilUs() || trust.score() >= config.modalityTrustFloor;
    }

    /** Safety may use a distinct near return inside one unambiguous observed vessel box. */
    private RadarBoxClusterer.Cluster riskEvidenceCluster(Track track, Observation observation,
            List<Observation> scene, Long sweepTime, long time, boolean vision, boolean trusted) {
        if (sweepTime == null) return null;
        var selected = trusted ? observation.cluster() : null;
        if (!vision || !trust(track, false, sweepTime)
                || selected != null && selected.rangeM() < config.redAlertRangeM) return selected;
        var near = observation.candidates().stream()
                .filter(candidate -> nearInside(candidate, observation.box(), sweepTime))
                .filter(candidate -> scene.stream().allMatch(other -> other.box().equals(observation.box())
                        || !inside(other.box(), candidate.u(), candidate.v())))
                .filter(candidate -> live.values().stream().filter(other -> other != track
                        && time >= other.lastDetectionUs && time - other.lastDetectionUs <= config.visionFreshUs)
                        .noneMatch(other -> inside(other.predictedBox(), candidate.u(), candidate.v())))
                .min(Comparator.comparingDouble(RadarBoxClusterer.Cluster::rangeM)).orElse(null);
        return near == null ? selected : near;
    }

    private boolean nearInside(RadarBoxClusterer.Cluster cluster, DetectionBox box, long sweepTime) {
        return cluster.valid(config) && cluster.radarSweepTimeUs() == sweepTime
                && cluster.rangeM() < config.redAlertRangeM && cluster.u() != null && cluster.v() != null
                && inside(box, cluster.u(), cluster.v());
    }

    private static boolean inside(DetectionBox box, double u, double v) {
        return box != null && u >= box.x1() && u <= box.x2() && v >= box.y1() && v <= box.y2();
    }

    private void append(Track track, Observation observation, boolean detected, TemporalAligner.PairedFrame paired,
                        Long sweepTime, List<Observation> competingObservations,
                        List<FrameTracks.Observation> snapshots, Outputs outputs) throws Exception {
        long time = paired.frame().eventTimeUs();
        track.age++;
        if (track.age > 1) entities.advance(track.id);
        var cluster = observation.cluster();
        boolean vision = detected && trust(track, true, time);
        boolean valid = cluster != null && cluster.valid(config);
        boolean trusted = valid && observation.conflict() == null && (vision || coastRadar(track, observation))
                && trust(track, false, time);
        boolean freshSweep = trusted && (track.lastRadarSweepTime == null || sweepTime > track.lastRadarSweepTime);
        String radarStatus = observation.conflict() != null ? observation.conflict() : sweepTime == null ? "no_radar_sweep"
                : cluster == null ? "no_cluster" : !valid ? "candidate_only" : !trusted ? "coast_candidate" : "valid";
        if ("unconfirmed_birth_radar".equals(radarStatus) && track.age == 1)
            audit(outputs, time, "RELINK_EVIDENCE", "REJECTED", "visual_bridge_radar_contradiction",
                    radarStatus, track.id, null, List.copyOf(track.candidates.keySet()), Map.of(), Map.of());
        if (vision) {
            track.visionMeasurements++;
            track.vision.record(time, config.visionFreshUs);
            track.lastVisionUs = time;
            entities.observe(track.id, time, paired.frame().frameRef());
        } else if (track.lastVisionUs == null || time - track.lastVisionUs > config.visionFreshUs) {
            track.vision.interrupt();
        }
        Long priorSweep = track.lastRadarSweepTime;
        if (trusted) {
            track.missingRadarFrames = 0;
            if (freshSweep) {
                if (track.firstRadarUs == null) {
                    track.firstRadarUs = sweepTime;
                    track.firstRange = cluster.rangeM();
                    track.firstRate = radialSpeed(cluster);
                }
                track.radar.record(sweepTime, config.radarFreshUs);
                track.lastRadarSweepTime = sweepTime;
                track.lastRangeM = cluster.rangeM();
                track.lastBearingDeg = cluster.bearingDeg();
                track.rangeRate = config.usesJointRadarAssociation() ? calibratedRate(cluster) : radialSpeed(cluster);
                track.radarError = cluster.rangeVarianceM2() == null ? config.radarRangeErrorM + cluster.widthM() / 2
                        : Math.sqrt(cluster.rangeVarianceM2());
                if (cluster.rangeVarianceM2() == null) track.filter.observeRadial(sweepTime, cluster.rangeM(), track.rangeRate);
                else track.filter.observeRadial(sweepTime, cluster.rangeM(), track.rangeRate, cluster.rangeVarianceM2());
                if (vision && cluster.u() != null && cluster.v() != null
                        && Double.isFinite(cluster.u()) && Double.isFinite(cluster.v())) {
                    track.radarOffsetU = cluster.u() - centerX(observation.box());
                    track.radarOffsetV = cluster.v() - centerY(observation.box());
                } else {
                    entities.observe(track.id, time, null);
                }
            }
            bindRadar(sweepTime, observation);
        } else {
            if (track.lastRadarSweepTime == null || time - track.lastRadarSweepTime > config.radarFreshUs) track.radar.interrupt();
            if (++track.missingRadarFrames == 2) missing(track, time, sweepTime, radarStatus, null, outputs);
        }
        boolean recentRadar = track.lastRadarSweepTime != null && time - track.lastRadarSweepTime <= config.radarFreshUs && trust(track, false, time) && observation.conflict() == null;
        boolean corroborated = vision && recentRadar && track.vision.corroborated(config);
        boolean newlyConfirmed = phase(track) == TrackPhase.TENTATIVE
                && (corroborated || track.vision.ready(config) || track.radar.ready(config))
                && !partialReturnAwaitingEvidence(track, time);
        if (newlyConfirmed) {
            String entity = entities.confirm(track.id, null, false);
            changedDependencies.add(track.id);
            changedDependencies.add(entity);
            if (!track.candidates.isEmpty()) track.pendingRiskAlias = true;
            var episode = machine(track, false);
            if (episode != null && episode.active()) {
                track.revision++;
                if (!track.pendingRiskAlias)
                    publishRiskOpen(track, episode, time, paired.emittedAtUs(), "IDENTITY_ALIAS", outputs);
            }
        }
        if (vision && phase(track) == TrackPhase.CONFIRMED && entities.operatorNumber(track.id) == 0
                && (track.visionMeasurements >= 3 || corroborated && track.candidates.isEmpty())
                && !awaitingOperatorNumber(track, time)) entities.assignOperatorNumber(track.id);
        boolean conflict = vision && valid && observation.conflict() != null;
        updateModality(track, time, vision, trusted, conflict);
        recordGate(track, time, vision, paired.detection(), sweepTime, valid, trusted, conflict, detected);
        var measured = vision ? observation.box() : null;
        Long lastVision = track.lastVisionUs;
        Long lastRadar = track.lastRadarSweepTime;
        boolean radarObserved = cluster != null && sweepTime != null
                && (priorSweep == null || sweepTime > priorSweep);
        var coverage = new ObservationCoverage(
                new ObservationCoverage.SensorObservation(detected, vision,
                        detected ? Long.valueOf(time) : lastVision,
                        ageUs(time, detected ? Long.valueOf(time) : lastVision),
                        detected ? observation.box().confidence() : null,
                        vision ? null : detected ? "vision_untrusted" : "no_detection"),
                new ObservationCoverage.SensorObservation(radarObserved, freshSweep,
                        radarObserved ? sweepTime : lastRadar,
                        ageUs(time, radarObserved ? sweepTime : lastRadar),
                        radarObserved ? (double) cluster.pointCount() : null,
                        freshSweep ? null : trusted ? "reused_sweep" : radarStatus));
        var riskCluster = riskEvidenceCluster(track, observation, competingObservations, sweepTime, time,
                vision, trusted);
        var machine = machine(track, freshSweep || riskCluster != null);
        boolean riskFreshSweep = riskCluster != null && sweepTime != null && (machine.lastSweepTimeUs() == null
                || sweepTime > machine.lastSweepTimeUs());
        if (machine != null && riskFreshSweep) {
            boolean clearSupported = vision || riskCluster == cluster && independentAnchor(track, riskCluster);
            if (riskCluster.rangeM() > config.clearAlertRangeM && observation.candidates().stream()
                    .anyMatch(alternate -> alternate.rangeM() < config.redAlertRangeM)) clearSupported = false;
            long riskTime = Math.max(time, sweepTime);
            emitTransition(track, machine, machine.observe(riskTime, sweepTime, riskCluster,
                            risingRisk(track, time), true, clearSupported),
                    time, paired.emittedAtUs(), outputs);
        } else if (machine != null && !coverage.radar().usable()) {
            // Gaps never count as clear sweeps. A duplicate sweep cannot consume a second observation.
            if (sweepTime != null && !trusted) machine.observe(time, sweepTime, null, false, false);
            coastAlert(track, time, paired.emittedAtUs(), interval(track, time) != null || conflict, coverage, outputs);
        }
        TrackState snapshot = snapshot(track, time, sweepTime);
        var lifecycle = switch (phase(track)) {
            case RETIRED, SUPPRESSED -> TrackLifecycle.RETIRED;
            case TENTATIVE -> TrackLifecycle.TENTATIVE;
            default -> coverage.vision().usable() || coverage.radar().usable()
                    ? TrackLifecycle.TRACKED : TrackLifecycle.COASTING;
        };
        var identity = new EntityIdentityState(entities.projectedId(track.id), snapshot.entityVersion(),
                phase(track), null, lastVision == null ? lastRadar : lastRadar == null ? lastVision : Long.valueOf(Math.max(lastVision, lastRadar)),
                entities.publicLabel(track.id));
        var covariance = new StateCovariance(track.filter.covarianceX(), track.filter.covarianceY(),
                track.filter.velocityVarianceX(), track.filter.velocityVarianceY(),
                track.filter.positionVelocityCovarianceX(), track.filter.positionVelocityCovarianceY(),
                track.filter.rangeVarianceM2());
        var measuredBox = measured == null ? null : new BoxEstimate(measured, time, time,
                track.filter.covarianceX(), track.filter.covarianceY(), true);
        var prediction = new DetectionBox(track.filter.centerX() - track.filter.width()/2, track.filter.centerY() - track.filter.height()/2,
                track.filter.centerX() + track.filter.width()/2, track.filter.centerY() + track.filter.height()/2, 0, -1, "prediction");
        long predictedUntil = lastSupport(track) + coastDurationUs();
        if (measured == null) {
            // Publish kinematics and sensor state after the image prediction becomes stale.
            long visibleUs = Math.max(trusted ? 240_000 : 125_000,
                    frameCadenceUs > 100_000 ? coastDurationUs() : 2 * frameCadenceUs);
            predictedUntil = Math.min(predictedUntil, track.lastDetectionUs + visibleUs);
            if (phase(track) == TrackPhase.TENTATIVE || centerX(prediction) < 0
                    || centerX(prediction) >= imageWidthPx || centerY(prediction) < 0
                    || centerY(prediction) >= imageHeightPx) predictedUntil = time - 1;
        }
        var predictedBox = time > predictedUntil || !boundedImage(track) ? null : new BoxEstimate(prediction, time, predictedUntil,
                track.filter.covarianceX(), track.filter.covarianceY(), false);
        var authoritative = new TrackSnapshot(TrackSnapshot.CURRENT_SCHEMA,
                java.util.Set.of("observationCoverage", "trackLifecycle", "entityIdentity", "stateCovariance", "measuredPredictedBox"),
                snapshot, coverage, lifecycle, identity, covariance, measuredBox, predictedBox, time,
                machine == null ? null : machine.view());
        DetectionBox legacyBox = vision || track.modality != ModalityState.RADAR_SUSTAINED ? observation.box() : null;
        var explanation = observation.explanation();
        if (explanation == null) explanation = new AssociationExplanation("LEGACY_BOX_WINDOW", null, Map.of(),
                trusted ? null : radarStatus, sweepTime, null);
        else if (!trusted && explanation.unmatchedReason() == null) explanation = new AssociationExplanation(
                explanation.method(), explanation.normalizedCost(), explanation.terms(),
                radarStatus, sweepTime, explanation.radarClusterIndex());
        FrameTracks.RadarPrediction radarPrediction = null;
        if (config.usesJointRadarAssociation() && !freshSweep && lastRadar != null && track.lastBearingDeg != null
                && time <= lastRadar + config.dualCoastMaxUs && track.filter.rangeAt(time) != null) {
            radarPrediction = new FrameTracks.RadarPrediction(track.lastBearingDeg, track.filter.rangeAt(time),
                    track.filter.rangeVarianceAt(time), lastRadar, time, lastRadar + config.dualCoastMaxUs);
        }
        snapshots.add(new FrameTracks.Observation(snapshot, legacyBox, cluster, radarStatus, authoritative,
                explanation, radarPrediction));
        var evidence = new EvidenceRingBuffer.Evidence(snapshot, trusted ? cluster : null,
                paired.frame().frameRef(), paired.frame().frameIndex(), observation.box(), radarStatus,
                machine != null && machine.active());
        EvidenceRingBuffer.nodeCache().append(evidenceKey(), evidence, config);
        if (measured != null && evidence.frameRef() != null)
            track.rememberMeasuredKeyframe(evidence, imageWidthPx, imageHeightPx);

    }

    private boolean partialReturnAwaitingEvidence(Track track, long time) {
        if (currentEgoConfidence <= 0 || track.competitionAtBirth || track.candidates.size() != 1) return false;
        long birth = entities.tracklet(track.id).firstUs();
        if (time - birth >= 360_000) return false;
        var prior = tracked(track.candidates.keySet().iterator().next());
        return prior != null && prior.lastDetectionUs < birth && birth - prior.lastDetectionUs <= 740_000
                && prior.lastRadarSweepTime != null && Math.abs(birth - prior.lastRadarSweepTime) <= config.radarFreshUs
                && boxArea(track.birthBox) < .40 * boxArea(prior.lastBox)
                && boxArea(track.lastBox) < .70 * boxArea(prior.lastBox)
                && !contradictoryBridgeRadar(prior, track);
    }

    private boolean awaitingOperatorNumber(Track track, long time) {
        long birth = entities.tracklet(track.id).firstUs();
        if (time - birth >= Math.min(config.relinkHardCapUs, config.relinkBaseUs)) return false;
        var h = track.hypothesis;
        if (h != null && h.terminal()) return false;
        String root = entities.resolve(track.id);
        return track.candidates.keySet().stream().map(this::tracked).filter(Objects::nonNull)
                .anyMatch(old -> measuredVisualFrames(old) >= 3 && old.lastDetectionUs < birth
                        && (h == null || h.candidates.contains(old.id))
                        && entities.canMerge(root, entities.resolve(old.id))
                        && !contradictoryBridgeRadar(old, track) && !edgeReturnContradiction(old, track, birth));
    }

    private static Long ageUs(long time, Long observationTime) {
        return observationTime == null ? null : Math.max(0, time - observationTime);
    }

    private TrackPhase phase(Track track) { return entities.tracklet(track.id).phase(); }

    private Blind activeBlind(String entity, long time) {
        var assessment = assessments.get(entity);
        var blind = assessment == null ? null : assessment.blind();
        return blind != null && time >= blind.fromUs() && time < blind.untilUs() ? blind : null;
    }

    private static void degradeBlind(Track track) {
        track.modality = ModalityState.BLIND_DEGRADED;
        track.range = null;
        track.uncertainty = null;
    }

    private void updateModality(Track track, long time, boolean vision, boolean radar, boolean conflict) {
        if (phase(track) != TrackPhase.SUPPRESSED && activeBlind(entities.resolve(track.id), time) != null
                && !radar && !conflict) {
            degradeBlind(track);
            return;
        }
        boolean vFresh = track.lastVisionUs != null && time - track.lastVisionUs <= config.visionFreshUs && trust(track, true, time);
        boolean rFresh = track.lastRadarSweepTime != null && time - track.lastRadarSweepTime <= config.radarFreshUs && trust(track, false, time);
        boolean vReady = vFresh && (track.vision.recovered(config.visionRecoveryHysteresisUs)
                || track.modality == ModalityState.UNKNOWN && vision);
        boolean rReady = rFresh && (track.radar.recovered(config.radarRecoveryHysteresisUs)
                || track.modality == ModalityState.UNKNOWN && radar);
        boolean dualLost = !vision && !radar && !vFresh && !rFresh;
        var estimate = interval(track, time);
        long radarAge = track.lastRadarSweepTime == null ? Long.MAX_VALUE : Math.max(0, time - track.lastRadarSweepTime);
        ModalityState next;
        if (phase(track) == TrackPhase.SUPPRESSED) next = ModalityState.SUPPRESSED;
        else if (conflict) next = ModalityState.CROSS_MODAL_CONFLICT;
        else if (vReady && rReady && (vision || radar)) next = ModalityState.BIMODAL_CONFIRMED;
        else if (rReady && radar) next = ModalityState.RADAR_SUSTAINED;
        else if (vReady && vision) next = ModalityState.VISION_HOLD_ESTIMATE;
        else if ((!vision && !radar || dualLost) && estimate != null && time - lastSupport(track) <= config.dualCoastMaxUs)
            next = ModalityState.DUAL_COAST_REACHABLE;
        else next = ModalityState.BLIND_DEGRADED;
        track.modality = next;
        boolean measured = radar && next != ModalityState.SUPPRESSED;
        boolean estimated = estimate != null && next != ModalityState.SUPPRESSED
                && trust(track, false, time) && (vision ? radarAge <= config.visionHoldMaxUs
                    : radarAge <= config.dualCoastMaxUs && time - lastSupport(track) <= config.dualCoastMaxUs);
        track.range = measured || estimated ? track.filter.rangeM() : null;
        track.uncertainty = track.range == null || estimate == null ? null
                : estimate.halfWidth() + Math.abs(estimate.center() - track.range);
        if (estimated && track.uncertainty != null && track.uncertainty > config.maxRangeUncertaintyM) {
            track.range = null;
            track.uncertainty = null;
        }
        if (track.range == null && (next == ModalityState.DUAL_COAST_REACHABLE
                || next == ModalityState.VISION_HOLD_ESTIMATE && track.lastRadarSweepTime != null)) {
            track.modality = ModalityState.BLIND_DEGRADED;
        }
    }

    private RangeInterval interval(Track track, long time) {
        if (track.lastRadarSweepTime == null || track.lastRangeM == null || track.radarError == null) return null;
        double dt = Math.max(0, time - track.lastRadarSweepTime) / 1_000_000.0;
        if (dt > Math.max(config.visionHoldMaxUs, config.dualCoastMaxUs) / 1_000_000.0) return null;
        Double rate = track.rangeRate;
        boolean knownRate = rate != null && Double.isFinite(rate) && Math.abs(rate) <= MAX_RADIAL_SPEED;
        double center = Math.max(0, track.lastRangeM + (knownRate ? rate * dt : 0));
        double error = knownRate ? config.radialSpeedErrorMps : MAX_RADIAL_SPEED;
        double halfWidth = track.radarError + error * dt + 0.5 * config.maxRadialAccelerationMps2 * dt * dt;
        if (halfWidth > config.maxRangeUncertaintyM) return null;
        double errorSpeed = error + config.maxRadialAccelerationMps2 * dt;
        double closing = knownRate ? -rate : 0;
        double fastest = Math.min(MAX_RADIAL_SPEED, closing + errorSpeed);
        double slowest = closing - errorSpeed;
        return new RangeInterval(center, halfWidth, fastest > 0 ? Math.max(0, center - halfWidth) / fastest : null,
                slowest > 0 ? (center + halfWidth) / slowest : null);
    }

    private boolean risingRisk(Track track, long time) {
        var interval = interval(track, time);
        return track.rangeRate != null && track.rangeRate < -config.radialSpeedErrorMps && interval != null
                && interval.ttcLower() != null && interval.ttcLower() * 1_000_000 <= config.ttcSafetyBudgetUs;
    }

    private void coastAlert(Track track, long time, long emittedAt, boolean hold, Outputs outputs) throws Exception {
        coastAlert(track, time, emittedAt, hold, null, outputs);
    }

    private void coastAlert(Track track, long time, long emittedAt, boolean hold, ObservationCoverage coverage,
                            Outputs outputs) throws Exception {
        var machine = machine(track, false);
        if (machine == null) return;
        boolean bothLost = track.lastVisionUs == null || time - track.lastVisionUs > config.visionFreshUs
                || track.modality == ModalityState.DUAL_COAST_REACHABLE;
        var bounds = interval(track, time);
        boolean dynamicRisk = bounds != null && (bounds.center() - bounds.halfWidth() < config.clearAlertRangeM
                || bounds.ttcLower() != null && bounds.ttcLower() * 1_000_000 <= config.ttcSafetyBudgetUs);
        double elapsed = track.lastRadarSweepTime == null ? 0 : Math.max(0, time - track.lastRadarSweepTime) / 1_000_000.0;
        boolean visionSupport = coverage == null ? !bothLost : coverage.vision().usable();
        boolean boundedHold = hold && (track.modality == ModalityState.CROSS_MODAL_CONFLICT && visionSupport
                || bounds != null && (dynamicRisk || elapsed * 1_000_000 < config.ttcSafetyBudgetUs));
        boolean evidenceMissing = coverage == null ? bothLost : !coverage.radar().usable();
        boolean evidenceUsable = activeBlind(entities.resolve(track.id), time) == null
                && (boundedHold || visionSupport);
        emitTransition(track, machine, machine.coast(time, evidenceUsable, evidenceMissing || !boundedHold), time, emittedAt, outputs);
    }

    private CloseRangeAlertStateMachine machine(Track track, boolean create) {
        return create ? alerts.computeIfAbsent(track.id, key ->
                new CloseRangeAlertStateMachine(config, entities.fragment(key).trackletId())) : alerts.get(track.id);
    }

    private void retryPending(Set<String> dependencies, long now, Outputs outputs) throws Exception {
        var readyDependencies = new LinkedHashSet<>(dependencies);
        var attempted = new LinkedHashSet<String>();
        var deferred = new LinkedHashSet<String>();
        do {
            changedDependencies.clear();
            for (var pending : ledger.ready(readyDependencies, command -> pendingRevisionTime(command, now))) {
                String id = revisionKey(pending.command());
                if (!attempted.add(id)) {
                    readyDependencies.stream().filter(pending.dependencies()::contains).forEach(deferred::add);
                    continue;
                }
                var command = pending.command();
                long effectiveNow = pendingRevisionTime(command, now);
                if (effectiveNow > pending.deadlineUs()
                        || command.expiresAtUs() != null && effectiveNow > command.expiresAtUs()) {
                    expireRevision(command, id, effectiveNow, outputs);
                } else {
                    executeRevision(command, id, outputs);
                }
            }
            readyDependencies.clear();
            readyDependencies.addAll(changedDependencies);
        } while (!readyDependencies.isEmpty());
        // Carry notifications for commands that already ran in this pass to the next trigger.
        changedDependencies.addAll(deferred);
    }

    private static boolean isIdentityReviewMerge(RevisionCommand command) {
        return RevisionCommand.MERGE_ENTITY.equals(command.operation()) && command.sourceAnomaly() != null
                && command.sourceAnomaly().type() == AnomalyEvent.Type.OCCLUSION_RELINK;
    }

    private long pendingRevisionTime(RevisionCommand command, long now) {
        return Math.max(isIdentityReviewMerge(command) ? latestFrameTimeUs : now, effectiveRevisionTime(command));
    }

    private long effectiveRevisionTime(RevisionCommand command) {
        if (isIdentityReviewMerge(command)) return "embedded-review-v1".equals(command.policyVersion())
                ? Math.max(latestFrameTimeUs, command.eventTimeUs()) : command.eventTimeUs();
        return Math.max(latestFrameTimeUs, Math.max(latestArrivalUs, command.eventTimeUs()));
    }

    private RevisionReceipt expireRevision(RevisionCommand command, String id, long now, Outputs outputs) throws Exception {
        var receipt = revisionOutcome(command, now, RevisionReceipt.EXPIRED, "revision_expired", true);
        ledger.record(id, command, receipt);
        outputs.update(structuralEvent(receipt, null, null));
        return receipt;
    }

    private static boolean scopeMatchesCommand(RevisionCommand command) {
        var scope = command.scope();
        if (scope == null) return true;
        String kind = scope.kind();
        return (kind == null || kind.isEmpty() || kind.equals(command.operation())
                || ("ENTITY".equals(kind) || "TRACKLET".equals(kind)) && command.targetInvariant() != null
                || command.rollbackOf() != null && "ROLLBACK".equals(kind))
                && (scope.startUs() == null || command.eventTimeUs() >= scope.startUs())
                && (scope.endUs() == null || command.eventTimeUs() <= scope.endUs());
    }

    private RevisionReceipt handleRevisionFailure(RevisionCommand command, String id, String reason,
                                                  boolean record, boolean notify, Outputs outputs) throws Exception {
        boolean explicitId = hasRevisionId(command);
        boolean missing = "missing_dependency".equals(reason) || "missing_tracklet".equals(reason)
                || "target_not_live".equals(reason) && ("RELINK_TRACK".equals(command.operation())
                        || "SUPPLEMENT_LATE_EVIDENCE".equals(command.operation()));
        if (explicitId && command.rollbackOf() == null && missing) return parkPending(command, id, outputs);
        var receipt = structuralRejection(command, reason);
        if (record || explicitId) ledger.record(id, command, receipt);
        if (notify) outputs.update(structuralEvent(receipt, null, null));
        return receipt;
    }

    private RevisionReceipt parkPending(RevisionCommand command, String id, Outputs outputs) throws Exception {
        if (ledger.pending(id) != null) return ledger.receipt(id);
        var deps = new LinkedHashSet<String>();
        addDependency(deps, command.targetId());
        addDependency(deps, command.canonicalTrackId());
        addDependency(deps, command.candidateTrackId());
        var payload = command.payload();
        if (payload != null && payload.isObject()) {
            payload.fields().forEachRemaining(field -> {
                String name = field.getKey();
                if ((name.endsWith("Id") || "origRoot".equals(name)) && field.getValue().isTextual()) {
                    addDependency(deps, field.getValue().asText());
                }
            });
            var members = payload.get("members");
            if (members != null && members.isArray()) {
                members.forEach(member -> { if (member.isTextual()) addDependency(deps, member.asText()); });
            }
        }
        if (command.scope() != null) {
            command.scope().trackletIds().forEach(value -> addDependency(deps, value));
            command.scope().canonicalEntityIds().forEach(value -> addDependency(deps, value));
        }
        if (deps.isEmpty()) return rejectRevision(command, id, "missing_dependency", true, outputs);
        boolean confirmed = deps.stream().anyMatch(dep -> entities.resolve(dep) != null);
        long gap = config.maxOcclusionGapUs;
        long deadline = command.expiresAtUs() != null ? command.expiresAtUs()
                : command.eventTimeUs() > Long.MAX_VALUE - gap ? Long.MAX_VALUE : command.eventTimeUs() + gap;
        long now = effectiveRevisionTime(command);
        if (now > deadline) return expireRevision(command, id, now, outputs);
        var enqueue = ledger.enqueue(new RevisionLedger.Pending(id, command, deps, deadline, confirmed));
        if (enqueue.evicted() != null) {
            var evicted = enqueue.evicted();
            rejectRevision(evicted.command(), evicted.id(), "pending_queue_evicted", true, outputs);
        }
        var receipt = enqueue.accepted()
                ? revisionOutcome(command, now, RevisionReceipt.WAITING, "awaiting_dependencies", false)
                : structuralRejection(command, "pending_queue_full");
        ledger.record(id, command, receipt);
        return receipt;
    }

    private static void addDependency(Set<String> deps, String value) {
        if (value != null && !value.isBlank()) deps.add(value);
    }

    private void resetClearStreaks(Track track) {
        var machine = machine(track, false);
        if (machine != null) machine.resetClearStreak();
    }

    private void recordGate(Track track, long time, boolean vision, DetectionResult detection, Long sweepTime,
                            boolean valid, boolean trusted, boolean conflict, boolean detected) {
        String visionGate = vision ? "PASSED" : detection == null || !("ok".equals(detection.status()) || "cached".equals(detection.status()))
                ? "MISSING" : detected ? "WEAK" : "NO_RETURN";
        String radarGate = trusted ? "PASSED" : conflict ? "PRESENT_CONFLICT" : sweepTime == null ? "MISSING"
                : valid ? "WEAK" : "NO_RETURN";
        track.gates.addLast(new GateSample(time, visionGate, radarGate, sweepTime));
        while (track.gates.peekFirst().time() < time - config.anomalyWindowUs || track.gates.size() > config.historyPerTarget)
            track.gates.removeFirst();
    }

    private void captureRadar(RadarSweepEvent sweep, boolean late) {
        int capacity = Math.max(1, config.historyPerClip);
        int pointCapacity = Math.max(1, config.historyPerClip) * 16;
        var points = sweep.points().stream().limit(pointCapacity).toList();
        rawSweeps.putIfAbsent(sweep.eventTimeUs(), new RawSweep(new RadarSweepEvent(sweep.scenarioId(), sweep.runId(),
                sweep.clipId(), sweep.eventTimeUs(), sweep.emittedAtUs(), points), new LinkedHashSet<>(), points.size() < sweep.points().size(), late));
        long cutoff = Math.min(latestFrameTimeUs, rawSweeps.lastKey()) - config.rawRadarHistoryUs;
        rawSweeps.headMap(cutoff, false).clear();
        while (rawSweeps.size() > capacity) rawSweeps.pollFirstEntry();
    }

    private void bindRadar(long sweepTime, Observation observation) {
        var raw = rawSweeps.get(sweepTime);
        if (raw == null) return;
        for (int index : observation.cluster().pointIndices()) {
            if (index < raw.sweep().points().size()) raw.bound().add(index);
        }
    }

    private void emitQuadrant(Track track, long time, Long sweepTime, Outputs outputs) throws Exception {
        var gate = track.gates.peekLast();
        if (gate == null) return;
        var window = track.gates.stream().toList();
        int visionCount = (int) window.stream().filter(sample -> "PASSED".equals(sample.vision())).map(GateSample::time).distinct().count();
        int radarCount = (int) window.stream().filter(sample -> "PASSED".equals(sample.radar())).map(GateSample::sweepTime).distinct().count();
        var type = visionCount > 0 ? radarCount > 0 ? AnomalyEvent.Type.BOTH_SUPPORTED : AnomalyEvent.Type.VISION_ONLY
                : radarCount > 0 ? AnomalyEvent.Type.RADAR_ONLY : AnomalyEvent.Type.NEITHER_SUPPORTED;
        boolean anomalous = type != AnomalyEvent.Type.BOTH_SUPPORTED || track.modality == ModalityState.CROSS_MODAL_CONFLICT
                || !track.candidates.isEmpty();
        if (!anomalous) { track.lastQuadrant = null; return; }
        if (track.lastQuadrant == type && !"PRESENT_CONFLICT".equals(gate.radar())) return;
        track.lastQuadrant = type;
        outputs.anomaly(windowed(track, time, type, track.modality.name(), sweepTime, null,
                track.revision, null, null, gate.vision(), gate.radar()));
    }

    private AnomalyEvent windowed(Track track, long time, AnomalyEvent.Type type, String detail, Long sweepTime,
                                  String candidateId, Long version, Long candidateVersion, RadarSweepEvent lateSweep,
                                  String visionStatus, String radarStatus) {
        long lowerBound = time - config.anomalyWindowUs;
        var window = track == null ? List.<GateSample>of() : track.gates.stream()
                .filter(sample -> sample.time() >= lowerBound && sample.time() <= time).toList();
        long start = window.isEmpty() ? lowerBound : window.get(0).time();
        int visionCount = (int) window.stream().filter(sample -> "PASSED".equals(sample.vision()))
                .map(GateSample::time).distinct().count();
        int radarCount = (int) window.stream().filter(sample -> "PASSED".equals(sample.radar()))
                .map(GateSample::sweepTime).distinct().count();
        var raw = sweepTime == null ? null : rawSweeps.get(sweepTime);
        if (radarStatus == null) {
            radarStatus = sweepTime == null ? "MISSING" : raw == null ? "PRESENT"
                    : raw.late() ? "LATE" : raw.sweep().points().isEmpty() ? "NO_RETURN" : "PRESENT";
        }
        if (track == null && sweepTime != null) radarCount = 1;
        var summary = new AnomalyEvent.EvidenceWindowSummary(start, time, visionCount, radarCount,
                visionStatus == null ? "UNKNOWN" : visionStatus, radarStatus);
        String target = track == null ? null : track.id;
        String entity = track == null ? null : entities.resolve(target);
        String key = entity != null ? entity : target != null ? target : "clip:" + clipId;
        String windowId = EntityIdentity.isolationKey(scenarioId, runId) + "/" + key.length() + ":" + key
                + "/" + start + "/" + config.policyVersion;
        return new AnomalyEvent(scenarioId, runId, target, time, type, detail, clipId, sweepTime, candidateId,
                version, candidateVersion, lateSweep, windowId, start, time, summary,
                unassociated(start, time + config.pairingWindowUs), entity, config.policyVersion);
    }

    AnomalyEvent refreshRelink(AnomalyEvent anomaly, TrackState state) {
        var track = live.get(state.targetId());
        var gate = track == null ? null : track.gates.peekLast();
        return windowed(track, state.eventTimeUs(), anomaly.type(), anomaly.detail(), state.radarSweepTimeUs(),
                null, state.revision(), null, null, gate == null ? "UNKNOWN" : gate.vision(),
                gate == null ? null : gate.radar());
    }

    List<ReviewInput.RawRadarSample> rawRadarSnapshot(AnomalyEvent event) {
        long start = event.windowStartUs() == null ? event.eventTimeUs() - config.anomalyWindowUs : event.windowStartUs();
        long end = event.windowEndUs() == null ? event.eventTimeUs() : event.windowEndUs();
        var window = radarWindow(start, end + config.pairingWindowUs).values().stream().toList();
        int from = Math.max(0, window.size() - 8);
        var result = new ArrayList<ReviewInput.RawRadarSample>();
        for (var raw : window.subList(from, window.size())) {
            if (raw.sweep().points().isEmpty()) {
                result.add(new ReviewInput.RawRadarSample(raw.sweep(), raw.bound(), raw.truncated(), raw.late()));
                continue;
            }
            var kept = new ArrayList<RadarPoint>();
            for (int i = 0; i < raw.sweep().points().size(); i++) {
                var point = raw.sweep().points().get(i);
                double velocity = Double.isFinite(point.compVelocityMps()) ? point.compVelocityMps() : point.dopplerMps();
                if (!raw.bound().contains(i) && point.rangeM() > 0 && point.rangeM() <= config.maximumRadarRangeM
                        && Double.isFinite(point.azimuthDeg()) && Double.isFinite(velocity)
                        && Double.isFinite(point.powerDb()) && point.powerDb() >= config.minimumRadarPower) kept.add(point);
            }
            kept.sort(Comparator.comparingDouble(RadarPoint::powerDb).reversed().thenComparingDouble(RadarPoint::rangeM));
            if (kept.size() > 16) kept.subList(16, kept.size()).clear();
            var sweep = raw.sweep();
            var compact = new RadarSweepEvent(sweep.scenarioId(), sweep.runId(), sweep.clipId(), sweep.eventTimeUs(),
                    sweep.emittedAtUs(), kept);
            result.add(new ReviewInput.RawRadarSample(compact, Set.of(), raw.truncated() || kept.size() < sweep.points().size(), raw.late()));
        }
        return List.copyOf(result);
    }

    private java.util.NavigableMap<Long, RawSweep> radarWindow(long start, long end) {
        return rawSweeps.subMap(start - config.pairingWindowUs, true, end, true);
    }

    private AnomalyEvent.UnassociatedRadarSummary unassociated(long start, long end) {
        if (rawSweeps.isEmpty()) return null;
        var window = radarWindow(start, end);
        if (window.isEmpty()) return null;
        var ranges = new java.util.DoubleSummaryStatistics();
        var bearings = new java.util.DoubleSummaryStatistics();
        var velocities = new java.util.DoubleSummaryStatistics();
        var quality = new java.util.DoubleSummaryStatistics();
        var indices = new ArrayList<Integer>();
        var refs = new ArrayList<String>();
        boolean truncated = false;
        for (var entry : window.entrySet()) {
            var raw = entry.getValue();
            truncated |= raw.truncated();
            for (int i = 0; i < raw.sweep().points().size(); i++) {
                if (raw.bound().contains(i)) continue;
                var point = raw.sweep().points().get(i);
                if (Double.isFinite(point.rangeM())) ranges.accept(point.rangeM());
                if (Double.isFinite(point.azimuthDeg())) bearings.accept(point.azimuthDeg());
                double speed = Double.isFinite(point.compVelocityMps()) ? point.compVelocityMps() : point.dopplerMps();
                if (Double.isFinite(speed)) velocities.accept(speed);
                if (Double.isFinite(point.powerDb())) quality.accept(point.powerDb());
                if (indices.size() < config.historyPerTarget) {
                    indices.add(i);
                    refs.add(clipId + "/radar/" + entry.getKey() + "/" + i);
                } else truncated = true;
            }
        }
        return new AnomalyEvent.UnassociatedRadarSummary(window.lastKey(), window.firstKey(), window.lastKey(),
                metric(bearings, true), metric(bearings, false), metric(ranges, true), metric(ranges, false),
                metric(velocities, true), metric(velocities, false), quality.getCount() == 0 ? null : quality.getAverage(),
                indices, refs, truncated, false);
    }

    private static Double metric(java.util.DoubleSummaryStatistics values, boolean min) {
        return values.getCount() == 0 ? null : min ? values.getMin() : values.getMax();
    }

    private void missing(Track track, long time, Long sweepTime, String reason, String visionStatus,
                         Outputs outputs) throws Exception {
        outputs.anomaly(windowed(track, time, AnomalyEvent.Type.MISSING_EVIDENCE, reason, sweepTime, null,
                track == null ? null : track.revision, null, null, visionStatus, null));
    }

    /** Earlier delivery may raise an alert using already-processed evidence. It cannot clear or align a sweep. */
    void previewRadarRisk(NavInputEvent event, Outputs outputs) throws Exception {
        if (event.sweep() == null || !scenarioId.equals(event.scenarioId()) || !runId.equals(event.runId())
                || !acceptsClip(event.clipId()) || aligner.isLateRadar(event)) return;
        raiseFromAvailableRadar(event.sweep(), event.emittedAtUs(), false, outputs);
    }

    /** An arrival-side raise can use an existing exclusive physical anchor without waiting for the image watermark. */
    private void raiseFromAvailableRadar(RadarSweepEvent sweep, long emittedAtUs, boolean ordered, Outputs outputs) throws Exception {
        long stamp = sweep.eventTimeUs();
        if (stamp <= lastRiskSweepUs || stamp < latestFrameTimeUs || live.isEmpty()) return;
        if (ordered) lastRiskSweepUs = stamp;
        var clusterer = new RadarBoxClusterer(config);
        var claims = new LinkedHashMap<Track, RadarBoxClusterer.Cluster>();
        var forecasts = new LinkedHashMap<Track, DetectionBox>();
        for (Track track : live.values()) {
            if (stamp - track.lastDetectionUs <= config.visionFreshUs)
                forecasts.put(track, radarArrivalBox(track, stamp));
        }
        for (var entry : forecasts.entrySet()) {
            Track track = entry.getKey();
            if (!trust(track, false, stamp)) continue;
            var episode = machine(track, false);
            if (episode != null && episode.active()) continue;
            var forecast = entry.getValue();
            var locals = clusterer.candidates(forecast, sweep);
            boolean radarAnchor = track.lastRadarSweepTime != null && stamp > track.lastRadarSweepTime
                    && stamp - track.lastRadarSweepTime <= coastDurationUs();
            if (radarAnchor) {
                var candidates = locals.stream().filter(c -> c.valid(config) && radarInnovation(track, c)
                        && projectionResidual(track, c) <= config.radarProjectionGatePx).toList();
                var selected = selectRadar(track, new Observation(forecast,
                        RadarBoxClusterer.preferred(candidates, config.clusterPolicy), candidates, null, 0));
                if (selected.cluster() != null && selected.cluster().rangeM() < config.redAlertRangeM
                        && selected.conflict() == null && candidates.stream().allMatch(candidate ->
                        candidate == selected.cluster() || sharesReturn(candidate, selected.cluster())
                                && candidate.rangeM() < config.redAlertRangeM)) {
                    claims.put(track, selected.cluster());
                    continue;
                }
            }
            // A stable camera track can anchor a new near return even when the main radial state follows a far return.
            if (!config.usesJointRadarAssociation() && track.lastVisionUs != null
                    && stamp - track.lastVisionUs <= config.visionFreshUs && track.vision.corroborated(config)
                    && boundedImage(track) && trust(track, true, stamp)) {
                var near = locals.stream().filter(c -> nearInside(c, forecast, stamp))
                        .filter(c -> forecasts.entrySet().stream().noneMatch(other -> other.getKey() != track
                                && inside(other.getValue(), c.u(), c.v())))
                        .min(Comparator.comparingDouble(RadarBoxClusterer.Cluster::rangeM)).orElse(null);
                if (near != null) claims.put(track, near);
            }
        }
        for (var entry : claims.entrySet()) {
            Track track = entry.getKey();
            var cluster = entry.getValue();
            if (cluster.rangeM() >= config.redAlertRangeM || live.values().stream().anyMatch(other -> other != track
                    && (sharesReturn(cluster, claims.get(other)) || iou(track.predictedBox(), other.predictedBox()) >= .25
                    && (other.lastRadarSweepTime == null || other.filter.rangeVarianceAt(stamp) == null
                    || other.filter.rangeVarianceAt(stamp) > 9 || radarInnovation(other, cluster))))) continue;
            var machine = machine(track, true);
            if (machine.active() || config.alertRaiseConsecutiveSweeps > 1) continue;
            var transition = machine.observe(stamp, stamp, cluster, false, true);
            emitTransition(track, machine, transition, stamp, emittedAtUs, outputs);
        }
    }

    private DetectionBox radarArrivalBox(Track track, long time) {
        double dt = (time - latestFrameTimeUs) / 1_000_000.0;
        var box = track.predictedBox();
        double dx = track.filter.velocityX() * dt, dy = track.filter.velocityY() * dt;
        return new DetectionBox(box.x1() + dx, box.y1() + dy, box.x2() + dx, box.y2() + dy,
                box.confidence(), box.classId(), box.className());
    }

    private void emitTransition(Track track, CloseRangeAlertStateMachine machine, CloseRangeAlertStateMachine.Transition transition,
                                long time, long emittedAt, Outputs outputs) throws Exception {
        if (transition == CloseRangeAlertStateMachine.Transition.NONE) return;
        track.revision++;
        if (transition == CloseRangeAlertStateMachine.Transition.ACTIVE && "close_range".equals(alertReason(machine, transition))) {
            publishRiskOpen(track, machine, time, emittedAt, null, outputs);
        } else {
            emitAlertUpdate(track, machine, time, emittedAt, alertReason(machine, transition), outputs);
        }
    }

    private void publishRiskOpen(Track track, CloseRangeAlertStateMachine machine, long time, long emittedAt,
                                 String projection, Outputs outputs) throws Exception {
        var warning = alert(track, machine, time, "close_range");
        var event = new FastSinkEvent("urgent_alert", scenarioId, runId, track.id, time, emittedAt,
                warning, snapshot(track, time, machine.lastSweepTimeUs()), 2, warning.canonicalEntityId(),
                warning.entityVersion(), null, null, projection);
        if (track.pendingRiskAlias || entities.resolve(track.id) == null) outputs.provisionalRisk(event);
        else outputs.urgent(event);
    }

    private static String alertReason(CloseRangeAlertStateMachine machine, CloseRangeAlertStateMachine.Transition transition) {
        return switch (transition) {
            case ACTIVE -> machine.justOpened() ? "close_range" : "observations_restored";
            case HELD -> "evidence_held";
            case DEGRADED -> "evidence_degraded";
            case CLEARED -> "radar_clear";
            case NONE -> throw new IllegalArgumentException("no transition");
        };
    }

    boolean applyRevisionCommand(RevisionCommand command, Outputs outputs) throws Exception {
        if (!validRevisionCommand(command)) return false;
        String id = revisionKey(command);
        var prior = ledger.receipt(id);
        if (prior != null) return !ledger.conflicts(id, command) && committedRevision(prior);
        return committedRevision(submit(command, outputs));
    }

    private Map<String, Long> observedVersions(RevisionCommand command) {
        var invariant = command.targetInvariant();
        if (invariant == null) return Map.of();
        var observed = new TreeMap<String, Long>();
        for (var binding : invariant.candidates()) {
            var fragment = entities.fragment(binding.targetId());
            if (fragment != null) observed.put("tracklet:" + fragment.trackletId(), fragment.trackletVersion());
        }
        command.expectedEntityVersions().keySet().forEach(id -> observed.put("entity:" + id, entities.version(id)));
        return observed;
    }

    private String invariantRejection(RevisionCommand command, Map<String, Long> observed) {
        var invariant = command.targetInvariant();
        var scope = command.scope();
        if (scope == null || !Objects.equals(scope.startUs(), invariant.startUs())
                || !Objects.equals(scope.endUs(), invariant.endUs())) return "scope_time_window";
        if (!TargetInvariant.digest(command.evidenceRefs()).equals(invariant.evidenceDigest())) return "evidence_digest";
        var targets = new LinkedHashSet<String>();
        for (var binding : invariant.candidates()) {
            if (!targets.add(binding.targetId())) return "scope_candidates";
            var current = entities.fragment(binding.targetId());
            if (current == null || !current.trackletId().equals(binding.trackletId())) return "tracklet_id";
            if (!Objects.equals(invariant.readVersions().get("tracklet:" + current.trackletId()), binding.trackletVersion())
                    || binding.trackletVersion() < 1 || current.trackletVersion() < binding.trackletVersion()) return "tracklet_version";
            var phase = entities.tracklet(binding.targetId()).phase();
            if (!Objects.equals(binding.canonicalEntityId(), entities.resolve(binding.targetId()))) return "entity_binding";
            // A re-acquisition reads the prior fragment as historical evidence. Normal retirement
            // leaves its identity intact, while suppression and retirement of the write target still conflict.
            boolean historicalCandidate = isIdentityReviewMerge(command)
                    && (binding.targetId().equals(command.candidateTrackId())
                    || binding.targetId().equals(command.targetId()))
                    && binding.phase() == TrackPhase.CONFIRMED;
            if (phase == TrackPhase.SUPPRESSED || phase == TrackPhase.RETIRED
                    && binding.phase() != TrackPhase.RETIRED && !historicalCandidate) return "tracklet_phase";
        }
        if (!targets.contains(command.targetId()) || !targets.containsAll(scope.trackletIds())) return "scope_candidates";
        if (command.candidateTrackId() != null && !scope.canonicalEntityIds().contains(command.candidateTrackId())
                && !targets.contains(command.candidateTrackId())) return "scope_candidates";
        var expectedWrites = new TreeMap<String, Long>();
        command.expectedEntityVersions().forEach((id, version) -> expectedWrites.put("entity:" + id, version));
        if (!invariant.writeVersions().equals(expectedWrites) || !expectedWrites.keySet().stream()
                .allMatch(key -> Objects.equals(invariant.readVersions().get(key), expectedWrites.get(key)))) return "write_set";
        for (String entity : scope.canonicalEntityIds()) if (!expectedWrites.containsKey("entity:" + entity)) return "write_set";
        for (var entry : invariant.writeVersions().entrySet())
            if (!Objects.equals(entry.getValue(), observed.get(entry.getKey()))) return "entity_topology";
        return null;
    }

    private RevisionReceipt executeRevision(RevisionCommand command, String id, Outputs outputs) throws Exception {
        var invariant = command.targetInvariant();
        if (invariant == null) return executeRevisionChecked(command, id, outputs);
        var observed = observedVersions(command);
        String conflict = invariantRejection(command, observed);
        var updates = new ArrayList<SlowSinkEvent>();
        Outputs staged = new Outputs() {
            public void urgent(FastSinkEvent event) throws Exception { outputs.urgent(event); }
            public void tracks(FrameTracks event) throws Exception { outputs.tracks(event); }
            public void anomaly(AnomalyEvent event) throws Exception { outputs.anomaly(event); }
            public void update(SlowSinkEvent event) { updates.add(event); }
        };
        var receipt = conflict == null ? executeRevisionChecked(command, id, staged)
                : handleRevisionFailure(command, id, conflict.startsWith("scope_") ? "scope_mismatch" : "invariant_conflict",
                        true, true, staged);
        boolean committed = committedRevision(receipt);
        boolean rebased = invariant.readVersions().entrySet().stream()
                .anyMatch(entry -> observed.getOrDefault(entry.getKey(), Long.MIN_VALUE) > entry.getValue());
        var detail = new DecisionAuditEvent("REVISION_COMMIT", committed && rebased ? "REBASED_APPLIED" : receipt.status(),
                receipt.reason(), conflict == null && "assessment_write_conflict".equals(receipt.reason()) ? "assessment" : conflict,
                command.targetId(), id, invariant.candidates().stream().map(TargetInvariant.Binding::trackletId).toList(),
                observed, committed ? observedVersions(command) : Map.of(), command.policyVersion());
        var enriched = receipt.withDecisionAudit(detail);
        ledger.enrich(id, enriched);
        boolean published = false;
        for (var update : updates) {
            if (update.revisionReceipt() == receipt) {
                outputs.update(new SlowSinkEvent(update.type(), update.scenarioId(), update.runId(), update.targetId(),
                        update.eventTimeUs(), update.emittedAtUs(), update.alert(), update.track(), update.anomaly(),
                        update.schemaVersion(), update.canonicalEntityId(), update.entityVersion(), enriched,
                        update.identityChange(), update.reviewStatus(), detail, update.commit()));
                published = true;
            } else outputs.update(update);
        }
        if (!published) outputs.update(new SlowSinkEvent("track_update", scenarioId, runId, command.targetId(),
                effectiveRevisionTime(command), effectiveRevisionTime(command), null, null, null, 2, null, 0,
                null, null, null, detail));
        return enriched;
    }

    private RevisionReceipt executeRevisionChecked(RevisionCommand command, String id, Outputs outputs) throws Exception {
        long now = effectiveRevisionTime(command);
        if (command.expiresAtUs() != null && now > command.expiresAtUs()) return expireRevision(command, id, now, outputs);
        boolean pending = ledger.pending(id) != null;
        if (!scopeMatchesCommand(command)) return handleRevisionFailure(command, id, "scope_mismatch", true, true, outputs);
        if (isAssessmentRevision(command)) return applyAssessmentRevision(command, outputs);
        if (isStructuralRevision(command)) return applyStructuralRevision(command, outputs);
        if (("RELINK_TRACK".equals(command.operation()) || "RELINK".equals(command.operation()))
                && command.sourceAnomaly() != null
                && command.sourceAnomaly().type() == AnomalyEvent.Type.OCCLUSION_RELINK)
            return handleRevisionFailure(command, id, "authoritative_merge_required", true, true, outputs);

        Track current = live.get(command.targetId());
        String reason = versionRejection(command, current);
        try {
            if (reason == null || "target_not_live".equals(reason)) {
                checkRevisionTrackScope(command, command.targetId());
                if ("RELINK_TRACK".equals(command.operation()) || "RELINK".equals(command.operation())) {
                    String candidate = command.candidateTrackId();
                    if (candidate == null && current != null && current.candidates.size() == 1) {
                        candidate = current.candidates.keySet().iterator().next();
                    }
                    if (candidate != null) {
                        checkRevisionTrackScope(command, candidate);
                        if (hasRevisionId(command) && "RELINK_TRACK".equals(command.operation())
                                && !retired.containsKey(candidate) && (entities.tracklet(candidate) == null
                                        || live.containsKey(candidate))) reason = "missing_tracklet";
                    }
                }
            }
        } catch (IllegalArgumentException rejected) {
            reason = rejected.getMessage();
        }
        if (reason != null) return handleRevisionFailure(command, id, reason, false, pending, outputs);

        long emittedAt = Math.max(latestArrivalUs, command.eventTimeUs());
        boolean applied = switch (command.operation()) {
            case "RELINK_TRACK", "RELINK" -> relink(command, current, emittedAt, outputs);
            case "ALERT_NOTE_MISSING" -> noteMissing(command, current, emittedAt, outputs);
            case "SUPPLEMENT_LATE_EVIDENCE" -> supplement(command, current, emittedAt, outputs);
            default -> false;
        };
        if (!applied) return handleRevisionFailure(command, id, "scope_or_operation_safety_gate", false, pending, outputs);
        var receipt = new RevisionReceipt(scenarioId, runId, command.clipId(), command.commandId(), command.targetId(),
                command.eventTimeUs(), emittedAt, RevisionReceipt.APPLIED, command.operation(), current.revision,
                command.revisionId(), command.scope(), List.of(), Map.of(), Map.of(), command.evidenceRef(),
                command.rollbackOf(), true);
        ledger.record(id, command, receipt);
        if (pending) outputs.update(structuralEvent(receipt, null, snapshotAtRevision(current)));
        return receipt;
    }

    private boolean validRevisionCommand(RevisionCommand command) {
        return command != null && scenarioId.equals(command.scenarioId()) && runId.equals(command.runId())
                && clipId.equals(command.clipId()) && command.commandId() != null && !command.commandId().isBlank()
                && command.operation() != null;
    }

    private static boolean committedRevision(RevisionReceipt receipt) {
        return RevisionReceipt.APPLIED.equals(receipt.status()) || RevisionReceipt.ROLLED_BACK.equals(receipt.status());
    }

    private boolean isAssessmentRevision(RevisionCommand command) {
        String originalId = command.rollbackOf();
        if (originalId == null) return isAssessmentOperation(command.operation());
        var original = ledger.receipt(originalId);
        return assessmentHistory.containsKey(originalId) || original != null && isAssessmentOperation(original.reason());
    }

    private static boolean isAssessmentOperation(String operation) {
        return RevisionCommand.SET_MODALITY_TRUST.equals(operation) || RevisionCommand.BLIND_ZONE_ASSESS.equals(operation);
    }

    private static boolean isStructuralRevision(RevisionCommand command) {
        return command.rollbackOf() != null || RevisionCommand.MERGE_ENTITY.equals(command.operation())
                || RevisionCommand.SPLIT_ENTITY.equals(command.operation())
                || RevisionCommand.REJECT_FALSE_TRACK.equals(command.operation());
    }

    static String revisionKey(RevisionCommand command) {
        return hasRevisionId(command) ? command.revisionId() : command.commandId();
    }

    static boolean hasRevisionId(RevisionCommand command) {
        return command.revisionId() != null && !command.revisionId().isBlank();
    }

    private String versionRejection(RevisionCommand command, Track current) {
        if (!RevisionLedger.versionsMatch(command.expectedEntityVersions(), entities)) return "version_conflict";

        if (current == null) return "target_not_live";

        // Recheck alert evidence at commit. A new alert revision does not invalidate identity evidence.

        if (command.targetInvariant() == null && !identityVersionMatches(command, current)) return "identity_version_conflict";

        if ("ALERT_NOTE_MISSING".equals(command.operation())) {

            if (current.missingRadarFrames < 2) return "evidence_restored";

            if (activeAlerts(current).isEmpty()) return "alert_no_longer_active";

        }

        return null;

    }

    RevisionReceipt submit(RevisionCommand command, Outputs outputs) throws Exception {
        var replay = replayReceipt(command);
        if (replay != null) return replay;
        if (!validRevisionCommand(command)) return structuralRejection(command, "scope_or_operation_safety_gate");
        String id = revisionKey(command);
        var receipt = executeRevision(command, id, outputs);
        if (committedRevision(receipt) && !changedDependencies.isEmpty()) {
            retryPending(changedDependencies, Math.max(latestFrameTimeUs, latestArrivalUs), outputs);
        }
        return receipt;
    }

    RevisionReceipt replayReceipt(RevisionCommand command) {
        if (command == null || !scenarioId.equals(command.scenarioId()) || !runId.equals(command.runId())) return null;
        String id = revisionKey(command);
        var prior = ledger.receipt(id);
        if (prior != null && (hasRevisionId(command) || validRevisionCommand(command))) {
            if (ledger.conflicts(id, command)) return structuralRejection(command, "revision_id_conflict");
            if (RevisionReceipt.REJECTED.equals(prior.status())) return prior;
            return new RevisionReceipt(scenarioId, runId, command.clipId(), command.commandId(), command.targetId(), command.eventTimeUs(),
                    effectiveRevisionTime(command), prior.finalized() ? "duplicate" : RevisionReceipt.WAITING, prior.reason(),
                    prior.version(), command.revisionId(), command.scope(), prior.canonicalEntityIds(), prior.beforeVersions(),
                    prior.afterVersions(), prior.decisionRef(), command.rollbackOf(), prior.finalized(), prior.decisionAudit());
        }
        return null;
    }

    private static boolean identityVersionMatches(RevisionCommand command, Track track) {
        return command.expectedVersion() >= track.lastIdentityRevision && command.expectedVersion() <= track.revision;
    }

    private void checkTrackVersion(RevisionCommand command, String trackId) {
        Track track = live.get(trackId);
        if (command.targetInvariant() == null && track != null && command.expectedVersion() >= 0 && !identityVersionMatches(command, track))
            throw new IllegalArgumentException("identity_version_conflict");
    }

    private RevisionReceipt applyAssessmentRevision(RevisionCommand command, Outputs outputs) throws Exception {
        String id = revisionKey(command);
        boolean rollback = command.rollbackOf() != null;
        String entity;
        try {
            if (!RevisionLedger.versionsMatch(command.expectedEntityVersions(), entities))
                throw new IllegalArgumentException("version_conflict");
            entity = rollback ? rollbackAssessment(command) : editAssessment(command, id);
        } catch (IllegalArgumentException rejected) {
            return handleRevisionFailure(command, id, rejected.getMessage(), true, true, outputs);
        }
        long time = Math.max(latestFrameTimeUs, command.eventTimeUs());
        var members = live.values().stream().filter(track -> entity.equals(entities.resolve(track.id))).toList();
        boolean assessBlind = !rollback && RevisionCommand.BLIND_ZONE_ASSESS.equals(command.operation());
        var alertUpdate = refreshAssessment(entity, members, time, assessBlind, command);
        var versions = Map.of(entity, entities.version(entity));
        Track target = live.get(command.targetId());
        if (target == null || !members.contains(target)) target = members.isEmpty() ? null : members.get(0);
        var receipt = new RevisionReceipt(scenarioId, runId, command.clipId(), command.commandId(), command.targetId(),
                command.eventTimeUs(), Math.max(latestArrivalUs, command.eventTimeUs()),
                rollback ? RevisionReceipt.ROLLED_BACK : RevisionReceipt.APPLIED,
                rollback ? "ROLLBACK" : command.operation(), target == null ? null : target.revision,
                command.revisionId(), command.scope(), List.of(entity), versions, versions, decisionRef(command),
                command.rollbackOf(), true);
        ledger.record(id, command, receipt);
        if (alertUpdate != null) outputs.update(alertUpdate);
        if (members.isEmpty()) outputs.update(structuralEvent(receipt, null, null));
        for (Track track : members) outputs.update(structuralEvent(receipt, null, snapshot(track, time, track.lastRadarSweepTime)));
        return receipt;
    }

    private String editAssessment(RevisionCommand command, String id) {
        boolean setTrust = RevisionCommand.SET_MODALITY_TRUST.equals(command.operation());
        double minimum = setTrust ? config.trustRevisionMinConfidence : config.blindRevisionMinConfidence;
        Double confidence = command.confidence();
        if (confidence == null || !Double.isFinite(confidence) || confidence < minimum)
            throw new IllegalArgumentException("insufficient_confidence");
        JsonNode payload = command.payload();
        long from = payloadLong(payload, command.eventTimeUs(), "fromUs", "startUs");
        Long deadline = command.scope() == null ? null : command.scope().endUs();
        if (deadline == null) deadline = command.expiresAtUs();
        long defaultUntil = deadline != null ? deadline
                : from > Long.MAX_VALUE - config.dualCoastMaxUs ? Long.MAX_VALUE : from + config.dualCoastMaxUs;
        long until = payloadLong(payload, defaultUntil, "untilUs", "endUs");
        if (until <= from) throw new IllegalArgumentException("invalid_assessment_window");

        String entityId = firstId(payloadId(command, "entityId", "canonicalEntityId", "targetId", "canonicalTrackId"),
                command.canonicalTrackId(), command.targetId());
        checkRevisionTrackScope(command, command.targetId());
        checkEntityScope(command, entityId, false);
        checkTrackVersion(command, command.targetId());
        String entity = entities.resolve(entityId);
        var previous = entity == null ? null : assessments.get(entity);
        var current = previous == null ? new ModalityAssessment(null, null, null) : previous;
        if (command.targetInvariant() != null) {
            String modality = payloadId(command, "modality");
            var priorTrust = "VISION".equalsIgnoreCase(modality) ? current.vision() : current.radar();
            if (setTrust && priorTrust != null && from < priorTrust.untilUs() && until > priorTrust.fromUs()
                    || !setTrust && current.blind() != null && from < current.blind().untilUs() && until > current.blind().fromUs())
                throw new IllegalArgumentException("assessment_write_conflict");
        }
        ModalityAssessment next;
        if (setTrust) {
            String modality = payloadId(command, "modality");
            boolean vision = "VISION".equalsIgnoreCase(modality);
            if (!vision && !"RADAR".equalsIgnoreCase(modality)) throw new IllegalArgumentException("invalid_modality");
            double score = payloadDouble(payload, Double.NaN, "trustScore");
            if (!Double.isFinite(score) || score < 0 || score > 1) throw new IllegalArgumentException("invalid_trust_score");
            var trust = new Trust(score, from, until);
            next = new ModalityAssessment(vision ? trust : current.vision(), vision ? current.radar() : trust, current.blind());
        } else {
            double low = payloadDouble(payload, 0, "rangeLowM", "lowM");
            double high = payloadDouble(payload, config.maxRangeUncertaintyM, "rangeHighM", "highM");
            if (!Double.isFinite(low) || !Double.isFinite(high) || low < 0 || high < low)
                throw new IllegalArgumentException("invalid_blind_range");
            next = new ModalityAssessment(current.vision(), current.radar(), new Blind(from, until, low, high, confidence));
        }
        if (entity == null) throw new IllegalArgumentException("missing_dependency");
        checkAssessmentTarget(command, entity);
        assessmentHistory.put(id, new AssessmentEdit(entity, previous));
        assessments.put(entity, next);
        return entity;
    }

    private String rollbackAssessment(RevisionCommand command) {
        String originalId = command.rollbackOf();
        var original = ledger.receipt(originalId);
        if (original == null || !RevisionReceipt.APPLIED.equals(original.status()))
            throw new IllegalArgumentException("missing_dependency");
        var edit = assessmentHistory.get(originalId);
        if (edit == null || rolledBackAssessments.contains(originalId))
            throw new IllegalArgumentException("rollback_requires_review");
        String entity = edit.entity();
        checkAssessmentTarget(command, entity);
        boolean subsequent = false;
        for (var item : assessmentHistory.entrySet()) {
            if (subsequent && entity.equals(item.getValue().entity()) && !rolledBackAssessments.contains(item.getKey()))
                throw new IllegalArgumentException("rollback_requires_review");
            if (originalId.equals(item.getKey())) subsequent = true;
        }
        if (edit.previous() == null) assessments.remove(entity);
        else assessments.put(entity, edit.previous());
        rolledBackAssessments.add(originalId);
        return entity;
    }

    private void checkAssessmentTarget(RevisionCommand command, String entity) {
        if (!withinTrackScope(command, command.targetId(), entity)) throw new IllegalArgumentException("scope_mismatch");
        checkTrackVersion(command, command.targetId());
    }

    private SlowSinkEvent refreshAssessment(String entity, List<Track> members, long time, boolean assessBlind,
                                            RevisionCommand command) {
        boolean blindActive = assessBlind && activeBlind(entity, time) != null;
        boolean anyDual = false;
        for (Track track : members) {
            boolean vision = recentVision(track, time);
            boolean radar = recentRadar(track, time);
            anyDual |= vision && radar;
            updateModality(track, time, vision, radar, vision && recentConflict(track, time));
            track.revision++;
        }
        changedDependencies.add(entity);
        if (!blindActive) return null;
        if (anyDual) return null;
        members.forEach(FusionEngine::degradeBlind);
        for (Track track : members) {
            var episode = machine(track, false);
            if (episode != null && episode.coast(time, false, true) == CloseRangeAlertStateMachine.Transition.DEGRADED)
                return revisionAlert(entity, track.id, episode, "blind_zone_assess", command);
        }
        return null;
    }

    private boolean recentVision(Track track, long time) {
        return track.lastVisionUs != null && time - track.lastVisionUs <= config.visionFreshUs && trust(track, true, time);
    }

    private boolean recentRadar(Track track, long time) {
        return track.lastRadarSweepTime != null && time - track.lastRadarSweepTime <= config.radarFreshUs
                && trust(track, false, time) && !recentConflict(track, time);
    }

    private boolean recentConflict(Track track, long time) {
        var gate = track.gates.peekLast();
        return gate != null && time - gate.time() <= config.radarFreshUs && "PRESENT_CONFLICT".equals(gate.radar());
    }

    private record StructuralEdit(EntityRegistry.Change change, String operation, String root, String other,
                                  Set<String> members, String summary, TrackState track) {}

    private boolean validAgentRelink(RevisionCommand command, Track target, RelinkHypothesis hypothesis,
                                     String survivor, String source) {
        if (target == null || hypothesis == null || hypothesis.terminal() || command.targetInvariant() == null
                || latestFrameTimeUs >= hypothesis.reviewUntil)
            return false;
        var anomaly = command.sourceAnomaly();
        String candidateId = command.candidateTrackId();
        var proposal = target.candidates.get(candidateId);
        Track old = tracked(candidateId);
        var evidence = command.payload();
        double visual = payloadDouble(evidence, Double.NaN, "relinkVisualScore");
        double margin = payloadDouble(evidence, Double.NaN, "relinkVisualMargin");
        double physicsScore = payloadDouble(evidence, Double.NaN, "relinkPhysicsScore");
        long gapUs = payloadLong(evidence, -1, "relinkPhysicsGapUs");
        return evidence != null && anomaly != null && anomaly.type() == AnomalyEvent.Type.OCCLUSION_RELINK
                && target.id.equals(command.targetId()) && target.id.equals(anomaly.targetId())
                && command.eventTimeUs() == anomaly.eventTimeUs() && command.eventTimeUs() < hypothesis.validUntil
                && Objects.equals(evidence.path("hypothesisId").asText(), hypothesis.id)
                && currentRelinkScope(evidence, hypothesis, target, old)
                && evidence.path("validUntil").asLong(-1) == hypothesis.validUntil
                && hypothesis.candidates.contains(candidateId) && proposal != null
                && proposal.proposedAtUs() <= command.eventTimeUs()
                && (anomaly.candidateTrackId() == null || candidateId.equals(anomaly.candidateTrackId()))
                && old != null && entities.tracklet(candidateId) != null
                && (entities.tracklet(candidateId).phase() == TrackPhase.RETIRED
                || old.missed > 0 && old.lastDetectionUs < entities.tracklet(target.id).firstUs()
                && entities.tracklet(target.id).firstUs() - old.lastDetectionUs <= 900_000)
                && (phase(target) == TrackPhase.CONFIRMED || phase(target) == TrackPhase.RETIRED)
                && survivor.equals(entities.resolve(candidateId)) && source.equals(entities.resolve(target.id))
                && evidence.path("relinkPhysicsFeasible").asBoolean(false)
                && Double.isFinite(physicsScore) && physicsScore >= 0
                && gapUs > 0 && gapUs <= config.maxOcclusionGapUs
                && Double.isFinite(visual) && (visual >= config.relinkMinVisualSim
                || evidence.path("relinkStableUnique").asBoolean() && !hypothesis.competing()
                && hypothesis.candidates.size() == 1 && config.supportsUniqueRelink(gapUs, physicsScore, visual,
                evidence.path("relinkUsablePairs").asInt(), evidence.path("relinkSpread").asDouble(1)))
                && config.supportsRelinkAge(gapUs, physicsScore, visual, evidence.path("relinkUsablePairs").asInt(),
                evidence.path("relinkSpread").asDouble(1), old.lastRadarSweepTime != null && target.firstRadarUs != null
                        && Math.abs(old.lastDetectionUs - old.lastRadarSweepTime) <= config.radarFreshUs
                        && target.firstRadarUs - entities.tracklet(target.id).firstUs() <= config.radarFreshUs)
                && Double.isFinite(margin)
                && margin >= (evidence.path("relinkJointMargin").asBoolean() ? .045 : config.relinkMinVisualMargin)
                && !edgeReturnContradiction(old, target, entities.tracklet(target.id).firstUs())
                && !contradictoryBridgeRadar(old, target);
    }

    private boolean currentRelinkScope(JsonNode proof, RelinkHypothesis hypothesis, Track target, Track predecessor) {
        long generation = proof.path("generation").asLong(-1);
        long epoch = proof.path("candidateGraphEpoch").asLong(-1);
        if (generation == hypothesis.generation && epoch == hypothesis.candidateGraphEpoch) return true;
        if (generation < 1 || epoch < 1 || epoch >= hypothesis.candidateGraphEpoch
                || hypothesis.generation - generation != hypothesis.candidateGraphEpoch - epoch) return false;
        if (predecessor == null || target.missed > 0 || !proof.path("relinkReviewedCandidates").isArray()) return false;
        var reviewed = new LinkedHashSet<String>();
        proof.path("relinkReviewedCandidates").forEach(value -> reviewed.add(value.asText()));
        if (!reviewed.containsAll(hypothesis.candidates)) return false;
        long time = latestFrameTimeUs;
        return live.values().stream().noneMatch(other -> other != target
                && competesForRelink(predecessor, target, other, time, other.lastRadarSweepTime));
    }

    private RevisionReceipt applyStructuralRevision(RevisionCommand command, Outputs outputs) throws Exception {
        String id = revisionKey(command);
        var alertUpdates = new ArrayList<SlowSinkEvent>();
        long numberBefore = RevisionCommand.MERGE_ENTITY.equals(command.operation())
                ? entities.highestOperatorNumber() : 0;
        StructuralEdit edit;
        try {
            if (!RevisionLedger.versionsMatch(command.expectedEntityVersions(), entities))
                throw new IllegalArgumentException("version_conflict");
            edit = command.rollbackOf() == null ? switch (command.operation()) {
                case RevisionCommand.MERGE_ENTITY -> mergeEntities(command, id, alertUpdates);
                case RevisionCommand.SPLIT_ENTITY -> splitEntity(command, id, alertUpdates);
                case RevisionCommand.REJECT_FALSE_TRACK -> rejectTrack(command, id, alertUpdates);
                default -> throw new IllegalArgumentException("scope_or_operation_safety_gate");
            } : rollbackStructure(command, id, alertUpdates);
        } catch (IllegalArgumentException rejected) {
            return handleRevisionFailure(command, id, rejected.getMessage(), command.rollbackOf() != null, true, outputs);
        }
        var change = edit.change();
        var identities = new LinkedHashSet<String>();
        if (edit.root() != null) identities.add(edit.root());
        change.members().stream().map(entities::resolve).filter(Objects::nonNull).sorted().forEach(identities::add);
        var identity = new EntityIdentity.IdentityChange(edit.operation(), scenarioId, runId, edit.root(),
                edit.other(), edit.members().stream().sorted().toList(), edit.summary());
        String status = command.rollbackOf() == null ? RevisionReceipt.APPLIED : RevisionReceipt.ROLLED_BACK;
        var receipt = new RevisionReceipt(scenarioId, runId, command.clipId(), command.commandId(), command.targetId(),
                command.eventTimeUs(), Math.max(latestArrivalUs, command.eventTimeUs()), status, edit.operation(),
                edit.track() == null ? null : edit.track().revision(), command.revisionId(), command.scope(),
                List.copyOf(identities), change.beforeVersions(), change.afterVersions(), decisionRef(command),
                command.rollbackOf(), true);
        ledger.record(id, command, receipt);
        var relinked = RevisionCommand.MERGE_ENTITY.equals(edit.operation())
                ? dormant.remove(edit.root()) : null;
        if (relinked != null) audit(outputs, effectiveRevisionTime(command), "DORMANT_POOL", "RELINKED", "identity_rewrite_applied",
                null, command.targetId(), id, List.of(edit.root()), change.beforeVersions(), change.afterVersions());
        var event = structuralEvent(receipt, identity, edit.track());
        var metadata = new SlowSinkEvent.CommitMetadata(++commitSequence,
                alertUpdates.stream().map(SlowSinkEvent::alert).toList());
        outputs.update(new SlowSinkEvent(event.type(), event.scenarioId(), event.runId(), event.targetId(),
                event.eventTimeUs(), event.emittedAtUs(), event.alert(), event.track(), event.anomaly(),
                event.schemaVersion(), event.canonicalEntityId(), event.entityVersion(), event.revisionReceipt(),
                event.identityChange(), event.reviewStatus(), event.decisionAudit(), metadata));
        for (var projection : alertUpdates) outputs.update(projection);
        if (RevisionCommand.MERGE_ENTITY.equals(edit.operation()) && numberBefore > 0) {
            long numberAfter = entities.highestOperatorNumber();
            if (numberAfter < numberBefore)
                audit(outputs, effectiveRevisionTime(command), "OPERATOR_NUMBER", "RECLAIMED",
                        "merged_trailing_number", numberBefore + "->" + numberAfter, command.targetId(), id,
                        List.of(edit.root(), edit.other()), Map.of(), Map.of());
        }
        return receipt;
    }

    private StructuralEdit mergeEntities(RevisionCommand command, String id, List<SlowSinkEvent> updates) {
        if (command.confidence() == null || !Double.isFinite(command.confidence())
                || command.confidence() < config.mergeRevisionMinConfidence)
            throw new IllegalArgumentException("insufficient_confidence");
        String survivorId = firstId(payloadId(command, "survivorEntityId", "survivorId", "canonicalTrackId"),
                command.canonicalTrackId(), command.targetId());
        String sourceId = firstId(payloadId(command, "sourceEntityId", "sourceId", "candidateTrackId", "targetId"),
                command.candidateTrackId(), command.targetId());
        checkEntityScope(command, survivorId, true);
        checkEntityScope(command, sourceId, true);
        String survivor = requireEntity(survivorId);
        String source = requireEntity(sourceId);
        var target = tracked(command.targetId());
        var h = target == null ? null : target.hypothesis;
        JsonNode token = command.payload() == null ? null : command.payload().get("hypothesisId");
        boolean relink = command.sourceAnomaly() != null && command.sourceAnomaly().type() == AnomalyEvent.Type.OCCLUSION_RELINK;
        if (!relink && target != null && !target.candidates.isEmpty())
            throw new IllegalArgumentException("authoritative_relink_required");
        Track historical = relink ? tracked(command.candidateTrackId()) : null;
        if (relink && h != null && h.hadCompetition && (measuredVisualFrames(target) < 3
                || historical != null && measuredVisualFrames(historical) < 3))
            throw new IllegalArgumentException("relink_insufficient_observed_frames");
        if (historical != null && target != null && contradictoryBridgeRadar(historical, target))
            throw new IllegalArgumentException("relink_radar_counter_evidence");
        if (relink && (token == null || !validAgentRelink(command, target, h, survivor, source)))
            throw new IllegalArgumentException("hypothesis_not_eligible_or_stale");
        if (relink && h.hadCompetition && command.payload().path("relinkUsablePairs").asInt() < 3
                && Math.min(measuredVisualFrames(target), measuredVisualFrames(historical)) < 2 * config.admissionMinObservations
                && weakBoundary(target.birthBox, historical.birthBox))
            throw new IllegalArgumentException("relink_short_competitive_boundary");
        if (relink && h.hadCompetition && command.payload().path("relinkStableUnique").asBoolean()
                && payloadDouble(command.payload(), 0, "relinkVisualScore") < config.relinkMinVisualSim
                && !hasRadarBridge(historical, target))
            throw new IllegalArgumentException("relink_competitive_history_requires_corroboration");
        if (!relink && token != null && (h == null || h.state != RelinkHypothesis.State.COMMIT_ELIGIBLE
                || !h.id.equals(token.asText()) || !Objects.equals(h.commandId, command.commandId())))
            throw new IllegalArgumentException("hypothesis_not_eligible_or_stale");
        if (relink && hasConflictingRelinkClaim(target, historical, survivor))
            throw new IllegalArgumentException("relink_predecessor_contested");
        var predecessor = relink ? live.get(command.candidateTrackId()) : null;
        if (relink && (live.values().stream().anyMatch(other -> other != target && other != predecessor
                && (survivor.equals(entities.resolve(other.id)) || source.equals(entities.resolve(other.id))))
                || !entities.canMerge(survivor, source)))
            throw new IllegalArgumentException("hypothesis_ownership_conflict");
        if (predecessor != null && (predecessor.missed == 0
                || predecessor.lastDetectionUs >= entities.tracklet(target.id).firstUs()))
            throw new IllegalArgumentException("hypothesis_ownership_conflict");
        var change = entities.merge(id, survivor, source, evidenceRefs(command), operator(command));
        if (predecessor != null) {
            live.remove(predecessor.id);
            retired.put(predecessor.id, predecessor);
            retireIdentity(predecessor.id);
        }
        if (relink && target.hypothesis != null) target.hypothesis.state = RelinkHypothesis.State.COMMITTED;
        if (relink && target != null) target.pendingRiskAlias = false;
        if (!source.equals(survivor)) dormant.remove(source);
        syncIdentity(change);
        transferRetiredRisk(change, relink);
        publishRiskAliases(change, command, updates);
        return new StructuralEdit(change, command.operation(), survivor, source, change.members(),
                "merged_into:" + survivor, snapshotAtRevision(tracked(command.targetId())));
    }

    private static int measuredVisualFrames(Track track) {
        int recordedKeyframes = track.measuredKeyframes == null ? 0 : track.measuredKeyframes.size();
        return Math.max(track.visionMeasurements, recordedKeyframes);
    }

    private boolean hasConflictingRelinkClaim(Track target, Track predecessor, String entity) {
        long birth = entities.tracklet(target.id).firstUs();
        return live.values().stream().anyMatch(other -> other != target && other != predecessor
                && other.hypothesis != null && !other.hypothesis.terminal()
                && latestFrameTimeUs < other.hypothesis.reviewUntil
                && measuredVisualFrames(other) >= 3
                && other.hypothesis.candidates.stream().anyMatch(id -> entity.equals(entities.resolve(id)))
                && blocksRelinkClaim(target, predecessor, other, birth));
    }

    private boolean blocksRelinkClaim(Track target, Track predecessor, Track other, long birth) {
        long otherBirth = entities.tracklet(other.id).firstUs();
        boolean overlappingWeakReturns = Math.abs(birth - otherBirth) <= 500_000
                && weakBoundary(target.birthBox, other.birthBox);
        return overlappingWeakReturns
                ? !radarDiscriminates(predecessor, target, other, target.lastRadarSweepTime)
                : otherBirth < birth;
    }

    private StructuralEdit splitEntity(RevisionCommand command, String id, List<SlowSinkEvent> updates) {
        if (command.confidence() == null || !Double.isFinite(command.confidence())
                || command.confidence() < config.splitRevisionMinConfidence)
            throw new IllegalArgumentException("insufficient_confidence");
        var members = new LinkedHashSet<String>();
        JsonNode requested = command.payload() == null ? null : command.payload().get("members");
        if (requested != null && !requested.isNull()) {
            if (!requested.isArray()) throw new IllegalArgumentException("invalid_split_members");
            for (JsonNode member : requested) {
                if (!member.isTextual() || member.asText().isBlank())
                    throw new IllegalArgumentException("invalid_split_members");
                members.add(member.asText());
            }
        } else if (command.scope() != null) {
            members.addAll(command.scope().trackletIds());
        }
        if (members.isEmpty()) throw new IllegalArgumentException("invalid_split_members");
        String originalId = firstId(payloadId(command, "originalEntityId", "origRoot", "entityId",
                "sourceEntityId", "sourceId", "targetId", "canonicalTrackId"), command.targetId(),
                command.canonicalTrackId(), command.candidateTrackId());
        checkEntityScope(command, originalId, false);
        for (String member : members) checkRevisionTrackScope(command, member);
        String original = requireEntity(originalId);
        // A legacy split can supply a current scoped entity version when its tracklet
        // observation predates a known merge. Membership is checked against that root below.
        if (!Objects.equals(command.expectedEntityVersions().get(original), entities.version(original)))
            checkTrackVersion(command, command.targetId());
        boolean missingMember = false;
        for (String member : members) {
            String owner = entities.tracklet(member) == null ? null : entities.resolve(member);
            if (owner == null) missingMember = true;
            else if (!original.equals(owner)) throw new IllegalArgumentException("invalid_split_members");
        }
        if (missingMember) throw new IllegalArgumentException(hasRevisionId(command) ? "missing_tracklet" : "invalid_split_members");
        var change = entities.split(id, original, members, evidenceRefs(command), operator(command));
        String branch = entities.resolve(members.iterator().next());
        syncIdentity(change);
        publishRiskAliases(change, command, updates);
        return new StructuralEdit(change, command.operation(), original, branch, members,
                "split_into:" + branch, snapshotAtRevision(tracked(command.targetId())));
    }

    private StructuralEdit rejectTrack(RevisionCommand command, String id, List<SlowSinkEvent> updates) {
        if (command.confidence() == null || !Double.isFinite(command.confidence())
                || command.confidence() < config.rejectRevisionMinConfidence)
            throw new IllegalArgumentException("insufficient_confidence");
        String trackId = firstId(payloadId(command, "trackletId", "trackId", "candidateTrackId", "targetId"),
                command.targetId(), command.candidateTrackId());
        checkRevisionTrackScope(command, trackId);
        if (entities.tracklet(trackId) == null) throw new IllegalArgumentException("missing_tracklet");
        String entity = entities.resolve(trackId);
        checkTrackVersion(command, trackId);
        Track track = tracked(trackId);
        boolean wasLive = live.containsKey(trackId);
        var change = entities.revise(id, trackId, true, evidenceRefs(command), operator(command));
        syncIdentity(change);
        var episode = alerts.remove(trackId);
        if (episode != null && episode.suspend(Math.max(latestFrameTimeUs, episode.lastEffectiveUs())))
            updates.add(revisionAlert(entity, trackId, episode, "rejected_false_track", command));
        TrackState state = track == null ? null : snapshotAtRevision(track, ModalityState.SUPPRESSED, null);
        live.remove(trackId);
        retired.remove(trackId);
        suppressions.put(id, new Suppression(trackId, track, wasLive, episode));
        return new StructuralEdit(change, command.operation(), entity, null, Set.of(trackId),
                "rejected_false_track", state);
    }

    private StructuralEdit rollbackStructure(RevisionCommand command, String id, List<SlowSinkEvent> updates) {
        String originalId = command.rollbackOf();
        var original = ledger.receipt(originalId);
        if (original == null || !RevisionReceipt.APPLIED.equals(original.status()))
            throw new IllegalArgumentException("missing_dependency");
        var suppression = suppressions.get(originalId);
        if (RevisionCommand.REJECT_FALSE_TRACK.equals(original.reason()) && suppression == null)
            throw new IllegalArgumentException("rollback_requires_review");
        if (suppression == null) checkTrackVersion(command, command.targetId());
        var change = entities.rollback(id, originalId, evidenceRefs(command), operator(command));
        if (suppression != null) {
            suppressions.remove(originalId);
            if (suppression.risk() != null) alerts.put(suppression.trackId(), suppression.risk());
            if (suppression.track() != null) {
                var restored = suppression.track();
                if (suppression.wasLive()) live.put(restored.id, restored);
                else retired.put(restored.id, restored);
            }
        }
        syncIdentity(change);
        publishRiskAliases(change, command, updates);
        String root = original.canonicalEntityIds().isEmpty() ? null : original.canonicalEntityIds().get(0);
        String other = change.members().stream().map(entities::resolve).filter(Objects::nonNull)
                .filter(entity -> !entity.equals(root)).sorted().findFirst().orElse(null);
        Set<String> members = suppression == null ? change.members() : Set.of(suppression.trackId());
        Track track = suppression == null ? tracked(command.targetId()) : suppression.track();
        return new StructuralEdit(change, "ROLLBACK", root, other, members, "rollback_of:" + originalId,
                snapshotAtRevision(track));
    }

    private void syncIdentity(EntityRegistry.Change change) {
        changedDependencies.addAll(change.beforeVersions().keySet());
        changedDependencies.addAll(change.afterVersions().keySet());
        changedDependencies.addAll(change.members());
        for (String member : change.members()) {
            Track track = tracked(member);
            if (track == null) continue;
            track.canonicalId = Objects.requireNonNullElse(entities.resolve(member), member);
            track.lastIdentityRevision = ++track.revision;
        }
    }

    private Track tracked(String id) {
        Track track = live.get(id);
        return track == null ? retired.get(id) : track;
    }

    private TrackState snapshotAtRevision(Track track) {
        return track == null ? null : snapshot(track, latestFrameTimeUs, track.lastRadarSweepTime);
    }

    private TrackState snapshotAtRevision(Track track, ModalityState modality, Double range) {
        return snapshot(track, latestFrameTimeUs, track.lastRadarSweepTime, modality, range);
    }

    private void transferRetiredRisk(EntityRegistry.Change change, boolean relink) {
        var owners = change.members().stream().filter(live::containsKey).sorted().toList();
        if (owners.size() != 1) return;
        String current = owners.get(0);
        var older = change.members().stream().filter(retired::containsKey)
                .filter(id -> alerts.get(id) != null && alerts.get(id).active()).sorted().toList();
        if (older.size() != 1) return;
        var currentEpisode = alerts.get(current);
        if (currentEpisode != null && currentEpisode.active()) {
            if (!relink) return;
            alerts.remove(current);
        }
        alerts.put(current, alerts.remove(older.get(0)));
    }

    private void publishRiskAliases(EntityRegistry.Change change, RevisionCommand command,
                                    List<SlowSinkEvent> updates) {
        for (String member : change.members().stream().sorted().toList()) {
            var machine = alerts.get(member);
            String entity = entities.resolve(member);
            if (machine != null && machine.active() && entity != null)
                updates.add(revisionAlert(entity, member, machine, "risk_alias_updated", command));
        }
    }

    private SlowSinkEvent revisionAlert(String root, String owner, CloseRangeAlertStateMachine machine,
                                        String reason, RevisionCommand command) {
        Track track = tracked(owner);
        long time = Math.max(command.eventTimeUs(), machine.lastEffectiveUs());
        long emitted = Math.max(latestArrivalUs, time);
        var transition = AlertTransition.valueOf(machine.state().name());
        var quality = switch (transition) {
            case ACTIVE -> AlertQuality.CONFIRMED;
            case HELD -> AlertQuality.ESTIMATED;
            default -> AlertQuality.DEGRADED;
        };
        long entityVersion = Objects.requireNonNullElse(entities.version(root), 0L);
        String target = owner == null ? root : owner;
        var alert = new AlertState(scenarioId, runId, target, time, machine.active(),
                machine.active() ? machine.lastRangeM() : null, reason, track == null ? 0 : track.revision,
                machine.alertId(), clipId, root, machine.lastSweepTimeUs(), root, entityVersion, quality, transition,
                machine.active() && track != null ? track.uncertainty : null,
                2, track == null ? null : track.modality, null);
        return new SlowSinkEvent("alert_update", scenarioId, runId, target, time, emitted, alert,
                null, null, 2, root, entityVersion, null, null, reason);
    }

    private RevisionReceipt rejectRevision(RevisionCommand command, String id, String reason, boolean record,
                                           Outputs outputs) throws Exception {
        var receipt = structuralRejection(command, reason);
        if (record) ledger.record(id, command, receipt);
        outputs.update(structuralEvent(receipt, null, null));
        return receipt;
    }

    private RevisionReceipt structuralRejection(RevisionCommand command, String reason) {
        return revisionOutcome(command, Math.max(latestArrivalUs, command.eventTimeUs()), RevisionReceipt.REJECTED, reason, true);
    }

    private RevisionReceipt revisionOutcome(RevisionCommand command, long now, String status, String reason, boolean finalized) {
        return new RevisionReceipt(scenarioId, runId, command.clipId(), command.commandId(), command.targetId(),
                command.eventTimeUs(), now, status, reason, null, command.revisionId(), command.scope(), List.of(),
                Map.of(), Map.of(), decisionRef(command), command.rollbackOf(), finalized);
    }

    private SlowSinkEvent structuralEvent(RevisionReceipt receipt, EntityIdentity.IdentityChange identity, TrackState state) {
        String root = state != null ? state.canonicalEntityId() : identity != null ? identity.survivorEntityId()
                : receipt.canonicalEntityIds().isEmpty() ? null : receipt.canonicalEntityIds().get(0);
        String target = state == null ? firstId(receipt.targetId(), root) : state.targetId();
        return new SlowSinkEvent("track_update", scenarioId, runId, target, receipt.eventTimeUs(), receipt.emittedAtUs(),
                null, state, null, 2, root, root == null ? 0 : entities.version(root), receipt, identity, receipt.status());
    }

    private String requireEntity(String id) {
        String entity = entities.resolve(id);
        if (entity == null) throw new IllegalArgumentException("missing_dependency");
        return entity;
    }

    private void checkRevisionTrackScope(RevisionCommand command, String trackId) {
        checkNotSuppressed(command, trackId);
        if (!withinTrackScope(command, trackId, entities.resolve(trackId))) {
            throw new IllegalArgumentException("scope_mismatch");
        }
    }

    private void checkNotSuppressed(RevisionCommand command, String trackId) {
        var tracklet = entities.tracklet(trackId);
        if (tracklet != null && tracklet.phase() == TrackPhase.SUPPRESSED) {
            if (hasRevisionId(command)) throw new IllegalArgumentException("already_suppressed");
            if (RevisionCommand.REJECT_FALSE_TRACK.equals(command.operation())) {
                throw new IllegalArgumentException("missing_tracklet");
            }
        }
    }

    private void checkEntityScope(RevisionCommand command, String id, boolean wholeEntity) {
        checkNotSuppressed(command, id);
        String entity = entities.resolve(id);
        if (!withinTrackScope(command, entities.tracklet(id) == null ? null : id, entity)) {
            throw new IllegalArgumentException("scope_mismatch");
        }
        if (wholeEntity && entity != null && command.scope() != null && !command.scope().trackletIds().isEmpty()
                && entities.entity(entity).members().keySet().stream().anyMatch(track -> !withinTrackScope(command, track, entity))) {
            throw new IllegalArgumentException("scope_mismatch");
        }
    }

    private boolean withinTrackScope(RevisionCommand command, String trackId, String entity) {
        var scope = command.scope();
        if (scope == null) return true;
        return (trackId == null || scope.trackletIds().isEmpty() || scope.trackletIds().contains(trackId))
                && (entity == null || scope.canonicalEntityIds().isEmpty() || scope.canonicalEntityIds().stream()
                        .map(entities::resolve).anyMatch(entity::equals));
    }

    private static String payloadId(RevisionCommand command, String... fields) {
        if (command.payload() == null) return null;
        for (String field : fields) {
            JsonNode value = command.payload().get(field);
            if (value != null && value.isTextual() && !value.asText().isBlank()) return value.asText();
        }
        return null;
    }

    private static JsonNode payloadNumber(JsonNode payload, String... fields) {
        if (payload == null) return null;
        for (String field : fields) {
            JsonNode value = payload.get(field);
            if (value == null || value.isNull()) continue;
            if (value.isNumber() || value.isTextual()) return value;
            throw new IllegalArgumentException("invalid_" + fields[0]);
        }
        return null;
    }

    private static double payloadDouble(JsonNode payload, double fallback, String... fields) {
        var value = payloadNumber(payload, fields);
        if (value == null) return fallback;
        try {
            return value.isNumber() ? value.doubleValue() : Double.parseDouble(value.asText().trim());
        } catch (NumberFormatException invalid) {
            throw new IllegalArgumentException("invalid_" + fields[0]);
        }
    }

    private static long payloadLong(JsonNode payload, long fallback, String... fields) {
        var value = payloadNumber(payload, fields);
        if (value == null) return fallback;
        try {
            return new java.math.BigDecimal(value.asText().trim()).longValueExact();
        } catch (NumberFormatException | ArithmeticException invalid) {
            throw new IllegalArgumentException("invalid_" + fields[0]);
        }
    }

    private static String firstId(String... ids) {
        for (String id : ids) if (id != null && !id.isBlank()) return id;
        return null;
    }

    private static List<String> evidenceRefs(RevisionCommand command) {
        if (!command.evidenceRefs().isEmpty() || command.evidenceRef() == null) return command.evidenceRefs();
        return List.of(command.evidenceRef());
    }

    private static String decisionRef(RevisionCommand command) {
        var refs = evidenceRefs(command);
        return firstId(payloadId(command, "decisionRef"), command.evidenceRef(),
                refs.isEmpty() ? null : refs.get(0), revisionKey(command));
    }

    private static String operator(RevisionCommand command) {
        return firstId(payloadId(command, "operator", "source"), command.commandId());
    }

    private boolean noteMissing(RevisionCommand command, Track track, long emittedAt, Outputs outputs) throws Exception {
        if (!matchesSource(command, AnomalyEvent.Type.MISSING_EVIDENCE) || track.missingRadarFrames < 2) return false;
        var active = activeAlerts(track);
        if (active.isEmpty()) return false;
        track.revision++;
        for (var machine : active) emitAlertUpdate(track, machine, command.eventTimeUs(), emittedAt, "missing_evidence", outputs);
        return true;
    }

    private boolean supplement(RevisionCommand command, Track track, long emittedAt, Outputs outputs) throws Exception {
        if (!matchesSource(command, AnomalyEvent.Type.LATE_RADAR)) return false;
        var sweep = command.sourceAnomaly().radarSweep();
        if (sweep == null || !scenarioId.equals(sweep.scenarioId()) || !runId.equals(sweep.runId())
                || !Objects.equals(command.clipId(), sweep.clipId()) || sweep.eventTimeUs() != command.eventTimeUs()
                || latestFrameTimeUs - sweep.eventTimeUs() > Math.min(config.lateRadarUs, 5_000_000)) return false;
        var history = EvidenceRingBuffer.nodeCache().read(new EvidenceRingBuffer.ClipKey(scenarioId, runId, command.clipId()),
                null, sweep.eventTimeUs() + config.pairingWindowUs);
        var match = LateRadarAssociation.uniqueCloseMatch(sweep, history, config);
        if (match == null || !track.id.equals(match.evidence().track().targetId())) return false;
        var active = activeAlerts(track);
        if (active.isEmpty()) return false;
        track.revision++;
        for (var machine : active) { machine.supplementClose(match.cluster()); lateUpdate(track, machine, match, emittedAt, outputs); }
        return true;
    }

    private void lateUpdate(Track track, CloseRangeAlertStateMachine machine, LateRadarAssociation.Match match,
                            long emittedAt, Outputs outputs) throws Exception {
        var cluster = match.cluster();
        String entity = entities.resolve(track.id);
        var note = new AlertState(scenarioId, runId, track.id, cluster.radarSweepTimeUs(), machine.active(),
                cluster.rangeM(), "late_close_evidence", track.revision, machine.alertId(), clipId,
                track.canonicalId, cluster.radarSweepTimeUs(), entity, Objects.requireNonNullElse(entities.version(entity), 0L),
                AlertQuality.CONFIRMED, alertTransition(machine), null, 2, track.modality, null);
        outputs.update(alertEvent(note, snapshot(track, latestFrameTimeUs, track.lastRadarSweepTime), emittedAt));
    }

    private boolean matchesSource(RevisionCommand command, AnomalyEvent.Type type) {
        var source = command.sourceAnomaly();
        return source != null && source.type() == type && scenarioId.equals(source.scenarioId())
                && runId.equals(source.runId()) && Objects.equals(command.clipId(), source.clipId())
                && source.eventTimeUs() == command.eventTimeUs()
                && (type == AnomalyEvent.Type.LATE_RADAR || Objects.equals(source.targetId(), command.targetId()));
    }

    private List<CloseRangeAlertStateMachine> activeAlerts(Track track) {
        var machine = machine(track, false);
        return machine != null && machine.active() ? List.of(machine) : List.of();
    }

    private boolean relink(RevisionCommand command, Track current, long emittedAt, Outputs outputs) throws Exception {

        String oldId = command.candidateTrackId();

        if (oldId == null && current.candidates.size() == 1) oldId = current.candidates.keySet().iterator().next();

        var proposal = current.candidates.get(oldId);

        Track old = retired.get(oldId);

        if (current.ambiguousRelink || proposal == null || old == null || !old.canonicalId.equals(command.canonicalTrackId())

                || old.revision != proposal.version() || !Objects.equals(command.expectedCanonicalVersion(), old.revision)

                || command.eventTimeUs() < proposal.proposedAtUs() || command.eventTimeUs() > latestFrameTimeUs

                || latestFrameTimeUs - old.lastDetectionUs > Math.min(config.maxOcclusionGapUs, 5_000_000)

                || live.values().stream().anyMatch(track -> track != current && track.canonicalId.equals(old.canonicalId))) return false;

        current.canonicalId = old.canonicalId;

        current.candidates.clear();

        current.lastIdentityRevision = ++current.revision;

        retired.remove(old.id);

        var state = snapshot(current, latestFrameTimeUs, current.lastRadarSweepTime);
        outputs.update(new SlowSinkEvent("track_update", scenarioId, runId, current.id, command.eventTimeUs(), emittedAt,
                null, state, null, 2, state.canonicalEntityId(), state.entityVersion(), null, null, null));

        for (var machine : activeAlerts(current)) {

            emitAlertUpdate(current, machine, command.eventTimeUs(), emittedAt, "relink", outputs);

        }

        return true;

    }

    private void emitAlertUpdate(Track track, CloseRangeAlertStateMachine machine, long time, long emittedAt,

                                 String reason, Outputs outputs) throws Exception {

        outputs.update(alertEvent(alert(track, machine, time, reason),
                snapshot(track, latestFrameTimeUs, track.lastRadarSweepTime), emittedAt));

    }

    private SlowSinkEvent alertEvent(AlertState alert, TrackState track, long emittedAt) {
        return new SlowSinkEvent("alert_update", scenarioId, runId, alert.targetId(), alert.eventTimeUs(), emittedAt,
                alert, track, null, 2, alert.canonicalEntityId(), alert.entityVersion(), null, alert.identityChange(), null);
    }

    private static AlertTransition alertTransition(CloseRangeAlertStateMachine machine) {
        var state = machine.state();
        return state == CloseRangeAlertStateMachine.Transition.NONE ? AlertTransition.LEGACY : AlertTransition.valueOf(state.name());
    }

    private AlertState alert(Track track, CloseRangeAlertStateMachine machine, long time, String reason) {
        String entity = entities.projectedId(track.id);
        var transition = alertTransition(machine);
        var quality = switch (transition) {
            case HELD -> AlertQuality.ESTIMATED;
            case DEGRADED -> AlertQuality.DEGRADED;
            case ACTIVE, CLEARED -> AlertQuality.CONFIRMED;
            default -> AlertQuality.UNKNOWN;
        };
        boolean unknown = transition == AlertTransition.DEGRADED;
        return new AlertState(scenarioId, runId, track.id, time, machine.active(), unknown ? null : machine.lastRangeM(), reason,
                track.revision, machine.alertId(), clipId, track.canonicalId, machine.lastSweepTimeUs(), entity,
                Objects.requireNonNullElse(entities.version(entity), 0L), quality, transition, unknown ? null : track.uncertainty, 2, track.modality, null);
    }

    private TrackState snapshot(Track track, long time, Long sweepTime) {
        return snapshot(track, time, sweepTime, track.modality, track.range);
    }

    private TrackState snapshot(Track track, long time, Long sweepTime, ModalityState modality, Double range) {
        var filter = track.filter;
        String entity = entities.resolve(track.id);
        return new TrackState(scenarioId, runId, track.id, time, filter.centerX(), filter.centerY(), filter.width(),
                filter.height(), filter.velocityX(), filter.velocityY(), range, range == null ? null : filter.radialVelocity(),
                track.age, track.missed, clipId, track.canonicalId, track.revision, sweepTime, entity,
                Objects.requireNonNullElse(entities.version(entity), 0L), phase(track), modality, track.uncertainty,
                track.lastVisionUs, track.lastRadarSweepTime, entities.fragment(track.id), entities.operatorNumber(track.id));
    }

    private boolean physicallyPlausible(Track old, Observation next, long time) {
        long lostUs = old.lastDetectionUs;
        double gap = (time - lostUs) / 1_000_000.0;
        if (gap <= 0 || time >= memoryExpiresAt(old) || !sameClass(old, next.box())) return false;
        DetectionBox box = next.box();
        double oldArea = Math.max(1, (old.lastBox.x2() - old.lastBox.x1())
                * (old.lastBox.y2() - old.lastBox.y1()));
        double areaRatio = (box.x2() - box.x1()) * (box.y2() - box.y1()) / oldArea;
        if (!Double.isFinite(areaRatio) || areaRatio < 0.06 || areaRatio > 16) return false;

        double spatial = Math.min(centerDistance(old.predictedBox(), box), centerDistance(old.lastBox, box));
        double sigma = Math.sqrt(Math.max(old.filter.covarianceX(), old.filter.covarianceY()));
        double speedReach = config.maxImageSpeedPxPerSecond * gap;
        double contextReach = 120 * old.edgeExitScore + 220 * old.egoMotionScore;
        double diagonal = Math.hypot(imageWidthPx, imageHeightPx);
        double reach = Math.min(diagonal, Math.max(140, speedReach + 3 * sigma + contextReach));
        if (spatial > reach) return false;

        boolean currentRadar = next.cluster() != null && next.cluster().valid(config);
        boolean previousRadar = old.lastRadarSweepTime != null && time - old.lastRadarSweepTime <= 2_000_000;
        if (!currentRadar || !previousRadar) return true;

        Double speed = radialSpeed(next.cluster());
        return projectionResidual(old, next.cluster()) <= config.radarProjectionGatePx * 1.5
                && (old.rangeRate == null || speed == null || Math.abs(old.rangeRate - speed)
                <= Math.max(4, 2 * config.radialSpeedErrorMps + config.maxRadialAccelerationMps2 * gap));
    }

    private double cost(Track track, Observation observation) {

        DetectionBox previous = track.predictedBox(), next = observation.box();

        double distance = centerDistance(previous, next);

        double overlap = iou(previous, next);

        boolean conflict = observation.conflict() != null;

        if (conflict && track.missed == 0) {

            // After an abrupt box resize, extrapolation can overshoot despite consecutive visual detections.

            overlap = Math.max(overlap, iou(track.lastBox, next));

        }

        boolean shortOverlappingCoast = track.missed > 0 && timeWithin(track.lastDetectionUs,
                latestFrameTimeUs, Math.max(config.trackletCoastUs, 250_000)) && overlap >= .35;
        if (!sameClass(track, next) || (conflict ? overlap < 0.45
                : distance > config.centerGatePx && !shortOverlappingCoast)) {

            return Double.POSITIVE_INFINITY;

        }

        double radarCost = conflict ? 0.15 : config.radarProjectionWeight
                * Math.min(2, projectionResidual(track, observation.cluster()) / config.radarProjectionGatePx)
                + 0.20 * observation.rangePenalty();

        return config.iouWeight * (1 - overlap)

                + config.centerDistanceWeight * Math.min(1, distance / config.centerGatePx) + radarCost;

    }

    private static boolean visualContinuity(Track track, DetectionBox previous, DetectionBox next, double minIou) {

        double widthRatio = (next.x2() - next.x1()) / (previous.x2() - previous.x1());

        double heightRatio = (next.y2() - next.y1()) / (previous.y2() - previous.y1());

        return sameClass(track, next) && widthRatio >= 0.6 && widthRatio <= 1.67

                && heightRatio >= 0.6 && heightRatio <= 1.67 && iou(previous, next) >= minIou;

    }

    private double projectionResidual(Track track, RadarBoxClusterer.Cluster cluster) {

        if (cluster == null || !cluster.valid(config) || track.radarOffsetU == null
                || cluster.u() == null || cluster.v() == null
                || !Double.isFinite(cluster.u()) || !Double.isFinite(cluster.v())) return 0;

        return Math.hypot(cluster.u() - (track.filter.centerX() + track.radarOffsetU),

                cluster.v() - (track.filter.centerY() + track.radarOffsetV));

    }

    private static boolean sameClass(Track track, DetectionBox box) {

        return track.classId < 0 || box.classId() < 0 || track.classId == box.classId();

    }

    private static double centerX(DetectionBox box) { return (box.x1() + box.x2()) / 2; }

    private static double centerY(DetectionBox box) { return (box.y1() + box.y2()) / 2; }

    private static double centerDistance(DetectionBox a, DetectionBox b) {

        return Math.hypot(centerX(a) - centerX(b), centerY(a) - centerY(b));

    }

    private static double iou(DetectionBox a, DetectionBox b) {

        double intersection = Math.max(0, Math.min(a.x2(), b.x2()) - Math.max(a.x1(), b.x1()))

                * Math.max(0, Math.min(a.y2(), b.y2()) - Math.max(a.y1(), b.y1()));

        double areaA = (a.x2() - a.x1()) * (a.y2() - a.y1());

        double areaB = (b.x2() - b.x1()) * (b.y2() - b.y1());

        return intersection / (areaA + areaB - intersection);

    }

}


