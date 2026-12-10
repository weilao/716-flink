package cn.ship716.nav.contract;

import java.io.Serializable;
import java.util.Set;

/** Authoritative orthogonal track snapshot. Legacy TrackState remains a wire-compatible projection. */
public record TrackSnapshot(int schemaVersion, Set<String> capabilities, TrackState legacy,
                            ObservationCoverage coverage, TrackLifecycle lifecycle, EntityIdentityState identity,
                            StateCovariance covariance, BoxEstimate measuredBox, BoxEstimate predictedBox,
                            long snapshotTimeUs, AlertView alert) implements Serializable {
    public record AlertView(String alertId, ModalityState.AlertTransition transition, boolean active,
                            String reason) implements Serializable {}

    public static final int CURRENT_SCHEMA = 1;
    public TrackSnapshot { capabilities = capabilities == null ? Set.of() : Set.copyOf(capabilities); }
}
