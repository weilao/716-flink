package cn.ship716.nav.contract;

import java.io.Serializable;
import java.util.List;

/** Sweep-local target footprint. Shared references never provide an identity or a range update. */
public record RadarTargetObservation(long radarSweepTimeUs, Status status, String primaryClusterRef,
                                     List<Subcluster> subclusters, List<Integer> pointIndices,
                                     FootprintCovariance footprintCovariance, Long lastTrustedReturnUs,
                                     Double rangeReferenceM) implements Serializable {
    public enum Status { exclusive, shared_unresolved, unresolved }

    public record Subcluster(String clusterRef, Status status, List<Integer> pointIndices) implements Serializable {
        public Subcluster { pointIndices = List.copyOf(pointIndices); }
    }

    /** Population covariance of the exclusive members in radar X/Z coordinates, in m?. */
    public record FootprintCovariance(double xx, double xz, double zz) implements Serializable {}

    public RadarTargetObservation {
        subclusters = List.copyOf(subclusters);
        pointIndices = List.copyOf(pointIndices);
    }
}
