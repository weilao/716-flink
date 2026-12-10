package cn.ship716.nav.contract;

import java.io.Serializable;

/** Per-modality observation freshness at one event-time snapshot. */
public record ObservationCoverage(int schemaVersion, SensorObservation vision, SensorObservation radar) implements Serializable {
    public static final int SCHEMA_VERSION = 1;
    public ObservationCoverage(SensorObservation vision, SensorObservation radar) {
        this(SCHEMA_VERSION, vision, radar);
    }

    public record SensorObservation(boolean observed, boolean usable, Long observationTimeUs, Long ageUs,
                                    Double quality, String rejectionReason) implements Serializable {
        public SensorObservation {
            if (ageUs != null && ageUs < 0) ageUs = 0L;
            if (!observed && usable) usable = false;
        }
        public static SensorObservation missing(Long lastTimeUs, long atUs, String reason) {
            Long age = lastTimeUs == null ? null : Math.max(0L, atUs - lastTimeUs);
            return new SensorObservation(false, false, lastTimeUs, age, null, reason);
        }
    }
    public boolean anyObserved() { return vision.observed() || radar.observed(); }
    public boolean fullyBlind() { return !vision.observed() && !radar.observed(); }
}
