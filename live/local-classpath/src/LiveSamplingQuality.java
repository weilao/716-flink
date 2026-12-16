package cn.ship716.nav.cluster;

import cn.ship716.nav.contract.EntityIdentity.TrackPhase;
import cn.ship716.nav.fusion.FrameTracks;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Best-effort feedback inside the live coordinator TM. No images, tracks or identities
 * are retained here. On failover the authoritative tracker restores from Flink state,
 * and the sampler starts at its normal service-rate stride until a fresh observation.
 */
public final class LiveSamplingQuality {
    private static final ConcurrentHashMap<String, LiveSamplingQuality> ACTIVE = new ConcurrentHashMap<>();
    private static final long FRESH_US = 600_000;
    private final String run;
    private final long admissionMs;
    private String clip;
    private long observationUs, burstStartMs;
    private int requested, boosted;
    private double busyUntilMs;

    static boolean enabled(JsonNode cfg) {
        return !cfg.path("bounded").asBoolean(true) && "live".equals(cfg.path("mediaMode").asText())
                && cfg.path("liveAdaptiveSampling").asBoolean(false)
                && cfg.path("liveQualitySampling").asBoolean(true);
    }

    LiveSamplingQuality(String run, long admissionMs) {
        if (admissionMs <= 0) throw new IllegalArgumentException("Invalid liveDetectorAdmissionMs");
        this.run = run;
        this.admissionMs = admissionMs;
        ACTIVE.put(run, this);
    }

    void close() { ACTIVE.remove(run, this); }

    synchronized void reset(String clip) {
        this.clip = clip;
        observationUs = Long.MIN_VALUE;
        requested = boosted = 0;
        burstStartMs = 0;
        busyUntilMs = 0;
    }

    public static void observe(FrameTracks frame) {
        if (!"ok".equals(frame.detectionStatus()) || frame.runId() == null ||
                !("live-sampled-onnx".equals(frame.detectionBackend()) ||
                  "live-bridge-onnx".equals(frame.detectionBackend()))) return;
        var sampler = ACTIVE.get(frame.runId());
        if (sampler != null) sampler.measured(frame);
    }

    private synchronized void measured(FrameTracks frame) {
        if (clip == null || !clip.equals(frame.clipId()) || frame.eventTimeUs() <= observationUs) return;
        observationUs = frame.eventTimeUs();
        requested = 0;
        for (var observation : frame.tracks()) {
            var t = observation.track();
            if (t == null || t.lastVisionUs() == null || t.trackPhase() == TrackPhase.SUPPRESSED
                    || t.trackPhase() == TrackPhase.RETIRED) continue;
            // Trigger once at the second genuine miss. An empty view must not keep
            // refreshing the burst, and a coast is never evidence of a missed ship.
            if (t.missedFrames() == 2 || (t.lastVisionUs() == observationUs
                    && t.trackPhase() == TrackPhase.TENTATIVE)) {
                requested = 1;
                break;
            }
            // The Kalman velocities are image pixels/s. This corresponds to a shift
            // of roughly half a box in four 25 fps frames, with a jitter floor.
            if (t.lastVisionUs() == observationUs &&
                    (Math.abs(t.velocityX()) > 3 * Math.max(12, t.width())
                     || Math.abs(t.velocityY()) > 3 * Math.max(12, t.height()))) requested = 2;
        }
    }

    /** Bound both the age at CameraMap admission and the duty cycle of extra inferences. */
    synchronized int stride(String clip, long eventUs, int normal, long nowMs, long ageMs) {
        if (requested == 0 || !clip.equals(this.clip) || eventUs <= observationUs
                || eventUs - observationUs > FRESH_US) return normal;
        if (boosted > 0 && nowMs - burstStartMs >= 800) boosted = 0;
        double waitingMs = Math.max(0, busyUntilMs - nowMs);
        if (boosted >= 2 || Math.max(0, ageMs) + waitingMs >= admissionMs) return normal;
        return Math.min(requested, normal);
    }

    /** Only the sensor clock bounds registration. Pacing and stride can change. */
    static boolean pairMotion(int previous, long previousUs, int current, long currentUs) {
        return previous >= 0 && current > previous && currentUs > previousUs
                && currentUs - previousUs > 0 && currentUs - previousUs <= 500_000;
    }

    synchronized void admitted(long nowMs, double serviceMs, boolean extra) {
        // Budget at most one queued observation. The detector still makes the final
        // age check using its calibrated clock immediately before invoking YOLO.
        busyUntilMs = Math.max(nowMs, Math.min(nowMs + admissionMs, busyUntilMs)) + serviceMs;
        if (extra && boosted++ == 0) burstStartMs = nowMs;
    }
}
