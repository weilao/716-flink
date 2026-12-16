package cn.ship716.nav.contract;



import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;

import java.util.Properties;



public final class FusionConfig implements java.io.Serializable {

    public enum ClusterPolicy { DOMINANT, NEAREST_VALID, KINEMATIC_CONSISTENT }



    public long detectionTimeoutMs = 600;

    public double boxInnerShrinkRatio = 0.0;

    public ClusterPolicy clusterPolicy = ClusterPolicy.KINEMATIC_CONSISTENT;

    public static final int DEFAULT_MAX_COAST_FRAMES = 9;

    /** Compatibility for callers that explicitly configured a legacy coast length. */
    public int maxCoastFrames = DEFAULT_MAX_COAST_FRAMES;
    public long trackletCoastUs = 450_000;
    /** Opt-in for sampled live video. Durations use capture time, including skipped frames. */
    public boolean liveIdentityTracking = false;
    /** Independent recordings in one online run must not share a scene. */
    public boolean liveClipBoundaries = false;
    public boolean liveVisualChecks = false;
    public String liveIdentityMediaRoot;
    public long liveIdentityWaitUs = 5_000_000;
    /** Calibrate only for a fixed camera installation. Zero disables the horizon cut. */
    public double minWaterlineBottomRatio = 0;
    public boolean liveRejectLargeCornerBoxes = false;
    public boolean liveConfirmedAlertsOnly = false;
    public double liveSameVesselConfidence = .65;

    public long maxOcclusionGapUs = 10_000_000;

    public long relinkBaseUs = 3_500_000;
    public long relinkEdgeExtensionUs = 1_500_000;
    public long relinkEgoMotionExtensionUs = 2_000_000;
    public long relinkRadarExtensionUs = 1_500_000;
    public long relinkFormationExtensionUs = 1_000_000;
    public long relinkHardCapUs = 10_000_000;
    private static final long MAX_RELINK_WINDOW_US = 30_000_000;
    public long relinkReviewLeaseUs = 15_000_000;

    public double cameraMotionMinConfidence = 0.35;
    public double cameraMotionMaxShiftPxPerFrame = 120.0;
    public double coastVelocityDampingPerSecond = 0.65;
    public double maxImageSpeedPxPerSecond = 480.0;
    public int frameWidthPx = 1920;
    public int frameHeightPx = 1080;

    private static final ObjectMapper JSON = new ObjectMapper();

    public long pairingWindowUs = 70_000;

    public long outOfOrderUs = 200_000;

    public long idleUs = 1_000_000;

    public long lateRadarUs = 5_000_000;

    public float detectionConfidence = 0.35f;

    public double kalmanQ = 12000.0;

    public double kalmanR = 9.0;

    public double iouWeight = 0.60;

    public double centerDistanceWeight = 0.35;

    public double radarProjectionWeight = 0.05;
    public double radarBoxProjectionWeight = 0.45;

    public double centerGatePx = 210.0;

    public double radarProjectionGatePx = 170.0;

    public double boxPaddingPx = 0.0;

    public double clusterWidthM = 2.0;

    public double minimumRadarPower = Double.NEGATIVE_INFINITY;

    public double maximumRadarRangeM = 250.0;

    public int minimumClusterPoints = 2;

    /** Independent polar clustering and target-level footprint assignment. */
    public boolean independentRadarAssociation = true;
    /** Disable to use the single-cluster joint tracker when independent association is enabled. */
    public boolean extendedRadarTargetAssociation = true;

    public boolean usesJointRadarAssociation() {
        return independentRadarAssociation && !extendedRadarTargetAssociation;
    }

    public boolean usesRadarTargetObservation() {
        return independentRadarAssociation && extendedRadarTargetAssociation;
    }
    public boolean suppressPersistentRadarBackground = true;
    /** Enable only for a source whose sign, units, timing and ego compensation were verified. */
    public boolean calibratedCompensatedRadialVelocity = false;

    public double redAlertRangeM = 20.0;

    public double clearAlertRangeM = 25.0;

    public int clearConsecutiveSweeps = 5;

    public long historyHorizonUs = 10_000_000;

    public int historyPerTarget = 32;

    public int historyPerClip = 256;



    public int slowConcurrency = 2;

    public int slowQueueCapacity = 16;
    public int perEntityConcurrency = 1;
    public int slowRetryBudget = 1;

    public long slowTimeoutMs = 15_000;

    public double relinkPhysicalEnvelopeMultiplier = 1.0;

    public double relinkMaxProjectionResidualPx = 100.0;

    public double relinkMinVisualSim = 0.82;

    public double relinkMinVisualMargin = 0.08;

    public double relinkPhysicsWeight = 0.30;

    public double relinkVisualWeight = 0.70;

    public double relinkMinJointScore = 0.70;

    /** Smoothstep over the uncertainty growth of a 1–8 s observation gap. */
    public static double relinkAgeWeight(long gapUs) {
        double t = Math.max(0, Math.min(1, (gapUs - 1_000_000.0) / 7_000_000.0));
        return t * t * (3 - 2 * t);
    }

    public boolean supportsUniqueRelink(long gapUs, double physics, double appearance, int pairs, double spread) {
        double age = relinkAgeWeight(gapUs);
        // A consistent multi-frame gallery supplies independent evidence during
        // early recovery. Increase the appearance and motion floors as the
        // event-time gap consumes more of the entity's memory.
        double floorGrowth = age * age * age;
        return pairs >= 3 && physics >= .69 + .09 * floorGrowth
                && appearance >= Math.min(relinkMinVisualSim, .80) + .13 * floorGrowth
                && spread <= .095 - .050 * age;
    }

    public boolean supportsRelinkAge(long gapUs, double physics, double appearance, int pairs, double spread,
                                    boolean freshRadarAtBothEnds) {
        double age = relinkAgeWeight(gapUs);
        double evidence = .66 * appearance + .34 * physics + (freshRadarAtBothEnds ? .05 : 0)
                + (pairs >= 3 && spread <= .15 ? .025 * (1 - spread / .15) : 0);
        return evidence >= .55 + .43 * age;
    }

    public long reviewWaitUs = 10_000_000;

    public long reviewMemoryTtlMs = 60_000;



    // P1 event-time and evidence policy defaults (times are microseconds).

    public String policyVersion = "p1";

    public int admissionMinObservations = 3;

    public long admissionMinDurationUs = 500_000;

    public long visionFreshUs = 500_000, radarFreshUs = 1_000_000;

    public long visionRecoveryHysteresisUs = 300_000, radarRecoveryHysteresisUs = 500_000;

    public long visionHoldMaxUs = 2_000_000, dualCoastMaxUs = 1_000_000;

    public long ttcSafetyBudgetUs = 3_000_000, alertDegradeAfterUs = 2_000_000;

    public long anomalyWindowUs = 2_000_000, lateArrivalGraceUs = 500_000;

    public int pendingResolutionCapacity = 256;

    public long dedupWindowUs = 5_000_000;

    public long rawRadarHistoryUs = 10_000_000;

    public int imageGalleryMaxEntries = 128;
    public double radarRangeErrorM = 0.5, radialSpeedErrorMps = 0.5, maxRadialAccelerationMps2 = 2.0;
    public double maxRangeUncertaintyM = 25.0;
    public int alertRaiseConsecutiveSweeps = 1;
    public double mergeRevisionMinConfidence = 0.8, splitRevisionMinConfidence = 0.8;
    public double rejectRevisionMinConfidence = 0.85, trustRevisionMinConfidence = 0.7, blindRevisionMinConfidence = 0.7;
    public double modalityTrustFloor = 0.5;



    public static FusionConfig fromJson(String json) throws IOException {

        return JSON.readerForUpdating(new FusionConfig()).readValue(json);

    }



    public FusionConfig override(Properties properties) throws IOException {

        for (String key : properties.stringPropertyNames()) {

            Object current;

            try { current = getClass().getField(key).get(this); }

            catch (ReflectiveOperationException e) { throw new IllegalArgumentException("Unknown FusionConfig property: " + key, e); }

            Object converted = JSON.convertValue(properties.getProperty(key), current.getClass());

            try { getClass().getField(key).set(this, converted); }

            catch (ReflectiveOperationException e) { throw new IllegalArgumentException("Cannot set FusionConfig property: " + key, e); }

        }

        return this;

    }

    public FusionConfig validate() {

        if (slowConcurrency < 1 || slowConcurrency > 2 || slowQueueCapacity < 0 || slowQueueCapacity > 16

                || perEntityConcurrency < 1 || perEntityConcurrency > 2
                || slowRetryBudget < 0 || slowRetryBudget > 3
                || slowTimeoutMs < 1 || slowTimeoutMs > 60_000 || reviewWaitUs < 1 || reviewWaitUs > 30_000_000

                || reviewMemoryTtlMs < (reviewWaitUs + 999) / 1000

                || !Double.isFinite(relinkPhysicalEnvelopeMultiplier) || relinkPhysicalEnvelopeMultiplier <= 0

                || !Double.isFinite(relinkMaxProjectionResidualPx) || relinkMaxProjectionResidualPx <= 0

                || relinkPhysicsWeight + relinkVisualWeight <= 0) {

            throw new IllegalArgumentException("Invalid slow-lane configuration");

        }

        for (double value : new double[]{relinkMinVisualSim, relinkMinVisualMargin, relinkPhysicsWeight,

                relinkVisualWeight, relinkMinJointScore}) {

            if (!(value >= 0 && value <= 1)) throw new IllegalArgumentException("Invalid relink score threshold");

        }

        if (pairingWindowUs < 0 || outOfOrderUs < 0 || idleUs <= 0 || lateRadarUs <= 0

                || detectionTimeoutMs < 1 || detectionTimeoutMs > 10_000 || maxCoastFrames < 0
                || trackletCoastUs < 0 || maxOcclusionGapUs <= 0 || liveIdentityWaitUs < 0
                || !(minWaterlineBottomRatio >= 0 && minWaterlineBottomRatio <= 1)
                || !(liveSameVesselConfidence > 0 && liveSameVesselConfidence <= 1)
                || alertRaiseConsecutiveSweeps < 1
                || liveIdentityTracking && admissionMinObservations < 2
                || relinkBaseUs <= 0 || relinkEdgeExtensionUs < 0 || relinkEgoMotionExtensionUs < 0
                || relinkRadarExtensionUs < 0 || relinkFormationExtensionUs < 0
                || relinkHardCapUs < relinkBaseUs || relinkHardCapUs > MAX_RELINK_WINDOW_US || relinkReviewLeaseUs <= 0
                || frameWidthPx < 1 || frameHeightPx < 1

                || historyHorizonUs <= 0 || historyPerTarget <= 0 || historyPerClip <= 0

                || !Double.isFinite(minimumRadarPower) && minimumRadarPower != Double.NEGATIVE_INFINITY

                || clusterPolicy == null || minimumClusterPoints < 2 || clearConsecutiveSweeps < 3) {

            throw new IllegalArgumentException("Invalid fusion timing, capacity or safety configuration");

        }

        for (double value : new double[]{kalmanQ, kalmanR, centerGatePx, radarProjectionGatePx,

                maximumRadarRangeM, redAlertRangeM, clearAlertRangeM, clusterWidthM,
                cameraMotionMaxShiftPxPerFrame, maxImageSpeedPxPerSecond}) {

            if (!Double.isFinite(value) || value <= 0) throw new IllegalArgumentException("Expected positive fusion threshold");

        }

        if (!Double.isFinite(cameraMotionMinConfidence) || cameraMotionMinConfidence < 0
                || cameraMotionMinConfidence > 1 || !Double.isFinite(coastVelocityDampingPerSecond)
                || coastVelocityDampingPerSecond < 0 || coastVelocityDampingPerSecond > 1) {
            throw new IllegalArgumentException("Invalid image motion configuration");
        }

        for (double value : new double[]{detectionConfidence, iouWeight, centerDistanceWeight,

                radarProjectionWeight, radarBoxProjectionWeight, boxInnerShrinkRatio, boxPaddingPx}) {

            if (!Double.isFinite(value) || value < 0) throw new IllegalArgumentException("Invalid fusion weight or box setting");

        }

        if (detectionConfidence > 1 || boxInnerShrinkRatio >= 1 || clusterWidthM > 2

                || redAlertRangeM > 20 || clearAlertRangeM < 25

                || !Double.isFinite(iouWeight + centerDistanceWeight + radarProjectionWeight)

                || iouWeight + centerDistanceWeight + radarProjectionWeight <= 0) {

            throw new IllegalArgumentException("Invalid fusion weights or alert safety thresholds");

        }

        return this;

    }

    public long relinkMemoryUs(double edgeExit, double egoMotion, double radarContinuity,
                               double formationConsistency) {
        double edge = unit(edgeExit);
        double ego = unit(egoMotion);
        double radar = unit(radarContinuity);
        double formation = unit(formationConsistency);
        double horizon = relinkBaseUs
                + relinkEdgeExtensionUs * edge
                + relinkEgoMotionExtensionUs * ego
                + relinkRadarExtensionUs * radar
                + relinkFormationExtensionUs * formation;
        return Math.min(Math.min(MAX_RELINK_WINDOW_US, relinkHardCapUs), Math.round(horizon));
    }

    private static double unit(double value) {
        return Double.isFinite(value) ? Math.max(0, Math.min(1, value)) : 0;
    }

}

