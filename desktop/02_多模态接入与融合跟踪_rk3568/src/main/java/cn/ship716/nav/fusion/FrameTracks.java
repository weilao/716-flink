package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.AssociationExplanation;
import cn.ship716.nav.contract.DetectionBox;
import cn.ship716.nav.contract.TrackState;
import cn.ship716.nav.contract.TrackSnapshot;
import cn.ship716.nav.contract.RadarTargetObservation;
import java.util.List;

public record FrameTracks(String scenarioId, String runId, String clipId, long eventTimeUs, long emittedAtUs,
                          int frameIndex, String frameRef, Long radarSweepTimeUs, String detectionStatus,
                          List<Observation> tracks, Double inferenceMs, String detectionBackend, Double detectionHttpLatencyMs,
                          Long visionTimeUs, Long radarTimeUs, SensorStatus visionStatus, SensorStatus radarStatus, List<RadarBoxClusterer.Cluster> radarClusters, List<RadarBackgroundModel.Assessment> radarPointAssessments,
                          List<RadarBoxClusterer.Cluster> shadowRadarClusters) {
    public enum SensorStatus { AVAILABLE, MISSING, UNAVAILABLE }
    public record RadarPrediction(double bearingDeg, double rangeM, double rangeVarianceM2,
                                  long lastMeasurementUs, long predictionTimeUs, long validUntilUs) {}
    public record Observation(TrackState track, DetectionBox bbox, RadarBoxClusterer.Cluster cluster,
                              String radarStatus, TrackSnapshot snapshot, AssociationExplanation associationExplanation,
                              RadarPrediction radarPrediction, RadarTargetObservation radarTargetObservation) {
        public Observation(TrackState track, DetectionBox bbox, RadarBoxClusterer.Cluster cluster,
                           String radarStatus, TrackSnapshot snapshot, AssociationExplanation associationExplanation,
                           RadarPrediction radarPrediction) {
            this(track, bbox, cluster, radarStatus, snapshot, associationExplanation, radarPrediction, null);
        }

        Observation withRadarTarget(RadarTargetObservation target) {
            return new Observation(track, bbox, cluster, radarStatus, snapshot, associationExplanation, radarPrediction, target);
        }
        public Observation(TrackState track, DetectionBox bbox, RadarBoxClusterer.Cluster cluster,
                           String radarStatus, TrackSnapshot snapshot) {
            this(track, bbox, cluster, radarStatus, snapshot, null, null);
        }
        public Observation(TrackState track, DetectionBox bbox, RadarBoxClusterer.Cluster cluster, String radarStatus) {
            this(track, bbox, cluster, radarStatus, null);
        }
    }
    public FrameTracks { tracks = List.copyOf(tracks); radarClusters=radarClusters==null?List.of():List.copyOf(radarClusters); radarPointAssessments=radarPointAssessments == null ? List.of() : List.copyOf(radarPointAssessments);
        shadowRadarClusters = shadowRadarClusters == null ? List.of() : List.copyOf(shadowRadarClusters); }
    public FrameTracks(String scenarioId, String runId, String clipId, long eventTimeUs, long emittedAtUs,
                       int frameIndex, String frameRef, Long radarSweepTimeUs, String detectionStatus,
                       List<Observation> tracks, Double inferenceMs, String detectionBackend, Double detectionHttpLatencyMs) {
        this(scenarioId, runId, clipId, eventTimeUs, emittedAtUs, frameIndex, frameRef, radarSweepTimeUs,
                detectionStatus, tracks, inferenceMs, detectionBackend, detectionHttpLatencyMs, eventTimeUs,
                radarSweepTimeUs, visionStatus(detectionStatus), radarSweepTimeUs == null ? SensorStatus.MISSING : SensorStatus.AVAILABLE, List.of(), List.of(), List.of());
    }
    static SensorStatus visionStatus(String status) {
        if ("ok".equals(status) || "cached".equals(status)) return SensorStatus.AVAILABLE;
        return status == null || "missing".equals(status) ? SensorStatus.MISSING : SensorStatus.UNAVAILABLE;
    }
}
