package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.FusionConfig;
import java.io.Serializable;

/** A physical tracklet's risk episodes, independent of canonical identity. */
public final class CloseRangeAlertStateMachine implements Serializable {
    public enum Transition { NONE, ACTIVE, HELD, DEGRADED, CLEARED }

    private final FusionConfig config;
    private final String idPrefix;
    private String alertId;
    private Transition state = Transition.NONE;
    private long lastSweepTimeUs = Long.MIN_VALUE;
    private long lastEffectiveUs = Long.MIN_VALUE;
    private long lastTrustedUs = Long.MIN_VALUE;
    private long episode;
    private int clearCount, raiseCount;
    private Double lastRangeM;
    private boolean justOpened;

    public CloseRangeAlertStateMachine(FusionConfig config, String idPrefix) {
        this.config = config;
        this.idPrefix = idPrefix;
    }

    public Transition observe(long time, cn.ship716.nav.contract.ObservationCoverage coverage,
                              RadarBoxClusterer.Cluster cluster, boolean ttcRisk, boolean recoveryReady) {
        return observe(time, coverage, cluster, ttcRisk, recoveryReady, true);
    }

    Transition observe(long time, cn.ship716.nav.contract.ObservationCoverage coverage,
                       RadarBoxClusterer.Cluster cluster, boolean ttcRisk, boolean recoveryReady,
                       boolean clearSupported) {
        var radar = coverage.radar();
        return observe(time, radar.observationTimeUs(), radar.usable() ? cluster : null, ttcRisk, recoveryReady,
                clearSupported);
    }

    public Transition observe(Long sweepUs, RadarBoxClusterer.Cluster cluster) {
        return observe(sweepUs == null ? lastEffectiveUs : sweepUs, sweepUs, cluster, false, true);
    }

    public Transition observe(long time, Long sweepUs, RadarBoxClusterer.Cluster cluster,
                              boolean ttcRisk, boolean recoveryReady) {
        return observe(time, sweepUs, cluster, ttcRisk, recoveryReady, true);
    }

    Transition observe(long time, Long sweepUs, RadarBoxClusterer.Cluster cluster,
                       boolean ttcRisk, boolean recoveryReady, boolean clearSupported) {
        if (time < lastEffectiveUs || sweepUs != null && sweepUs <= lastSweepTimeUs) return Transition.NONE;
        lastEffectiveUs = time;
        if (sweepUs != null) lastSweepTimeUs = sweepUs;
        boolean valid = sweepUs != null && cluster != null && cluster.radarSweepTimeUs() == sweepUs && cluster.valid(config);
        if (!valid) {
            resetClearStreak();
            raiseCount = 0;
            return Transition.NONE;
        }
        lastTrustedUs = time;
        lastRangeM = cluster.rangeM();
        if (state == Transition.NONE || state == Transition.CLEARED) {
            boolean close = lastRangeM < config.redAlertRangeM || ttcRisk;
            raiseCount = close ? raiseCount + 1 : 0;
            if (recoveryReady && raiseCount >= config.alertRaiseConsecutiveSweeps) {
                alertId = idPrefix + "/alert/" + ++episode;
                justOpened = true;
                return set(Transition.ACTIVE);
            }
            return Transition.NONE;
        }
        if (!recoveryReady) return Transition.NONE;
        if (lastRangeM <= config.clearAlertRangeM || ttcRisk || !clearSupported) resetClearStreak();
        else if (++clearCount >= config.clearConsecutiveSweeps) {
            resetClearStreak();
            raiseCount = 0;
            return set(Transition.CLEARED);
        }
        if (state == Transition.DEGRADED && lastRangeM > config.clearAlertRangeM) return Transition.NONE;
        return set(Transition.ACTIVE);
    }

    Transition confirmPrior(long time, long sweepUs, double rangeM) {
        if (state != Transition.NONE || config.alertRaiseConsecutiveSweeps > 1 || rangeM >= config.redAlertRangeM)
            return Transition.NONE;
        lastEffectiveUs = time;
        lastTrustedUs = sweepUs;
        lastSweepTimeUs = sweepUs;
        lastRangeM = rangeM;
        alertId = idPrefix + "/alert/" + ++episode;
        justOpened = true;
        return set(Transition.ACTIVE);
    }

    public Transition coast(long time, boolean hold, boolean allowHeld) {
        if (time < lastEffectiveUs || !active()) return Transition.NONE;
        lastEffectiveUs = time;
        if (time - lastTrustedUs >= config.alertDegradeAfterUs || !hold) return terminate(time, Transition.DEGRADED);
        return allowHeld ? set(Transition.HELD) : Transition.NONE;
    }

    boolean adoptActiveFrom(CloseRangeAlertStateMachine other) {
        if (active() || other == null || !other.active()) return false;
        alertId = other.alertId;
        state = other.state;
        lastSweepTimeUs = other.lastSweepTimeUs;
        lastEffectiveUs = other.lastEffectiveUs;
        lastTrustedUs = other.lastTrustedUs;
        lastRangeM = other.lastRangeM;
        clearCount = other.clearCount;
        raiseCount = other.raiseCount;
        justOpened = other.justOpened;
        return true;
    }

    boolean suspend(long time) {
        if (alertId == null || state == Transition.CLEARED) return false;
        lastEffectiveUs = time;
        resetClearStreak();
        raiseCount = 0;
        set(Transition.DEGRADED);
        return true;
    }

    public Transition terminate(long time, Transition terminal) {
        if (!active() || time < lastEffectiveUs) return Transition.NONE;
        lastEffectiveUs = time;
        resetClearStreak();
        raiseCount = 0;
        return set(terminal);
    }

    public boolean justOpened() { boolean opened = justOpened; justOpened = false; return opened; }

    public Transition supplementClose(RadarBoxClusterer.Cluster cluster) {
        if (cluster == null || !cluster.valid(config)) return Transition.NONE;
        lastRangeM = cluster.rangeM();
        lastSweepTimeUs = Math.max(lastSweepTimeUs, cluster.radarSweepTimeUs());
        lastTrustedUs = Math.max(lastTrustedUs, cluster.radarSweepTimeUs());
        return Transition.NONE;
    }

    private Transition set(Transition transition) {
        if (state == transition) return Transition.NONE;
        state = transition;
        return transition;
    }

    cn.ship716.nav.contract.TrackSnapshot.AlertView view() {
        if (state == Transition.NONE) return null;
        String reason = switch (state) {
            case ACTIVE -> "radar_supported";
            case HELD -> "evidence_held";
            case DEGRADED -> "evidence_degraded";
            case CLEARED -> "radar_clear";
            case NONE -> throw new IllegalStateException();
        };
        return new cn.ship716.nav.contract.TrackSnapshot.AlertView(alertId,
                cn.ship716.nav.contract.ModalityState.AlertTransition.valueOf(state.name()), active(), reason);
    }

    public void resetClearStreak() { clearCount = 0; }
    public boolean active() { return state == Transition.ACTIVE || state == Transition.HELD; }
    public Transition state() { return state; }
    public String alertId() { return alertId; }
    public Double lastRangeM() { return lastRangeM; }
    public long lastEffectiveUs() { return lastEffectiveUs; }
    public Long lastSweepTimeUs() { return lastSweepTimeUs == Long.MIN_VALUE ? null : lastSweepTimeUs; }
}