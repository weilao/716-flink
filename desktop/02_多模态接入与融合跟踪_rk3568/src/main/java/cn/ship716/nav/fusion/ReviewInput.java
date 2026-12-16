package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.AnomalyEvent;
import cn.ship716.nav.contract.RadarSweepEvent;
import java.io.Serializable;
import java.util.List;
import java.util.Map;
import java.util.Set;

public record ReviewInput(String reviewId, String attemptId, AnomalyEvent anomaly, long expiresAtUs,
                          Map<String, Long> candidateVersions, List<EvidenceRingBuffer.Evidence> history,
                          List<RawRadarSample> rawRadar, Map<String, Long> expectedEntityVersions,
                          cn.ship716.nav.contract.TrackState submissionBinding, EvidenceBundle evidenceBundle,
                          Long previousLocalMissUs) implements Serializable {
    // Older requests and all non-live reviews have no prior failed observation.
    public ReviewInput(String reviewId, String attemptId, AnomalyEvent anomaly, long expiresAtUs,
                       Map<String, Long> candidateVersions, List<EvidenceRingBuffer.Evidence> history,
                       List<RawRadarSample> rawRadar, Map<String, Long> expectedEntityVersions,
                       cn.ship716.nav.contract.TrackState submissionBinding, EvidenceBundle evidenceBundle) {
        this(reviewId, attemptId, anomaly, expiresAtUs, candidateVersions, history, rawRadar,
                expectedEntityVersions, submissionBinding, evidenceBundle, null);
    }
    public ReviewInput(String reviewId, String attemptId, AnomalyEvent anomaly, long expiresAtUs,
                       Map<String, Long> candidateVersions, List<EvidenceRingBuffer.Evidence> history,
                       List<RawRadarSample> rawRadar, Map<String, Long> expectedEntityVersions,
                       cn.ship716.nav.contract.TrackState submissionBinding) {
        this(reviewId, attemptId, anomaly, expiresAtUs, candidateVersions, history, rawRadar, expectedEntityVersions, submissionBinding, null);
    }
    public ReviewInput(String reviewId, String attemptId, AnomalyEvent anomaly, long expiresAtUs,
                       Map<String, Long> candidateVersions, List<EvidenceRingBuffer.Evidence> history,
                       List<RawRadarSample> rawRadar, Map<String, Long> expectedEntityVersions) {
        this(reviewId, attemptId, anomaly, expiresAtUs, candidateVersions, history, rawRadar, expectedEntityVersions, null);
    }

    public ReviewInput {
        candidateVersions = candidateVersions == null ? Map.of() : Map.copyOf(candidateVersions);
        history = history == null ? List.of() : List.copyOf(history);
        rawRadar = rawRadar == null ? List.of() : List.copyOf(rawRadar);
        expectedEntityVersions = expectedEntityVersions == null ? Map.of() : Map.copyOf(expectedEntityVersions);
    }

    public ReviewInput(String reviewId, String attemptId, AnomalyEvent anomaly, long expiresAtUs,
                       Map<String, Long> candidateVersions, List<EvidenceRingBuffer.Evidence> history) {
        this(reviewId, attemptId, anomaly, expiresAtUs, candidateVersions, history, List.of());
    }

    public ReviewInput(String reviewId, String attemptId, AnomalyEvent anomaly, long expiresAtUs,
                       Map<String, Long> candidateVersions, List<EvidenceRingBuffer.Evidence> history,
                       List<RawRadarSample> rawRadar) {
        this(reviewId, attemptId, anomaly, expiresAtUs, candidateVersions, history, rawRadar, Map.of());
    }

    public record RawRadarSample(RadarSweepEvent sweep, Set<Integer> associatedIndices,
                                 boolean truncated, boolean late) implements Serializable {
        public RawRadarSample {
            associatedIndices = Set.copyOf(associatedIndices);
        }
    }
}
