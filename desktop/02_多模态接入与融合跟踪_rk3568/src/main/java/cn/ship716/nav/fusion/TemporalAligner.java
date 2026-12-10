package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.DetectionResult;
import cn.ship716.nav.contract.FusionConfig;
import cn.ship716.nav.contract.ImageFrameEvent;
import cn.ship716.nav.contract.RadarSweepEvent;
import cn.ship716.nav.replay.NavInputEvent;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** Aligns media event time while measuring source idleness on a separate processing-arrival clock. */
public final class TemporalAligner implements Serializable {
    private static final long serialVersionUID = -7232919140948297952L;
    public record PairedFrame(ImageFrameEvent frame, DetectionResult detection, RadarSweepEvent sweep,
                              long emittedAtUs) {}
    public enum LateReason { PLAYBACK_DELAY, EVENT_TIME_WATERMARK }
    public record Result(List<PairedFrame> frames, RadarSweepEvent lateRadar, LateReason lateReason) {
        public Result(List<PairedFrame> frames, RadarSweepEvent lateRadar) {
            this(frames, lateRadar, null);
        }
    }
    private record PendingFrame(ImageFrameEvent frame, DetectionResult detection) implements Serializable {}

    private final FusionConfig config;
    private final TreeMap<Long, List<PendingFrame>> frames = new TreeMap<>();
    private final TreeMap<Long, RadarSweepEvent> sweeps = new TreeMap<>();
    private final long clipStartUs;
    private final boolean explicitInputEnd;
    private long imageProgress = Long.MIN_VALUE;
    private long radarProgress = Long.MIN_VALUE;
    private Long imageOrderedProgress, radarOrderedProgress, uniqueImageProgress;
    private transient long lastImageArrivalClockUs = Long.MIN_VALUE;
    private transient long lastRadarArrivalClockUs = Long.MIN_VALUE;
    private transient long arrivalClockUs = Long.MIN_VALUE;
    private transient long arrivalClockOriginUs = Long.MIN_VALUE;
    private transient boolean arrivalClockInitialized;
    private long maxEmittedAtUs = Long.MIN_VALUE;
    private long watermark = Long.MIN_VALUE;
    private long lastClosedFrame = Long.MIN_VALUE;

    public TemporalAligner(FusionConfig config, long clipStartUs) {
        this(config, clipStartUs, false);
    }

    TemporalAligner(FusionConfig config, long clipStartUs, boolean explicitInputEnd) {
        this.config = config;
        this.clipStartUs = clipStartUs;
        this.explicitInputEnd = explicitInputEnd;
        this.maxEmittedAtUs = clipStartUs;
    }

    boolean explicitInputEnd() { return explicitInputEnd; }

    /** Deterministic event-clock mode for offline replay and existing causal tests. */
    public Result accept(NavInputEvent event, DetectionResult detection) {
        return acceptInternal(event, detection, event.emittedAtUs(), false, false, false);
    }

    /**
     * Runtime mode: arrivalClockUs is a processing-time clock, while every watermark and pairing
     * comparison remains in media event-time. Do not pass emittedAtUs here in live Flink paths.
     */
    public Result accept(NavInputEvent event, DetectionResult detection, long processingArrivalClockUs) {
        return accept(event, detection, processingArrivalClockUs, false);
    }

    Result accept(NavInputEvent event, DetectionResult detection, long processingArrivalClockUs, boolean orderedLane) {
        return accept(event, detection, processingArrivalClockUs, orderedLane, false);
    }

    Result accept(NavInputEvent event, DetectionResult detection, long processingArrivalClockUs,
                  boolean orderedLane, boolean uniqueImageTimes) {
        boolean ordered = explicitInputEnd && orderedLane;
        return acceptInternal(event, detection, processingArrivalClockUs, true, ordered, ordered && uniqueImageTimes);
    }

    private Result acceptInternal(NavInputEvent event, DetectionResult detection, long clockUs, boolean processingClock,
                                  boolean orderedLane, boolean uniqueImageTimes) {
        updateArrivalClock(clockUs, processingClock);
        maxEmittedAtUs = Math.max(maxEmittedAtUs, event.emittedAtUs());
        RadarSweepEvent late = null;
        LateReason lateReason = null;
        long time = event.eventTimeUs();
        if (event.frame() != null) {
            if (time > lastClosedFrame) {
                imageProgress = Math.max(imageProgress, time);
                if (orderedLane) imageOrderedProgress = imageOrderedProgress == null
                        ? time : Math.max(imageOrderedProgress, time);
                if (uniqueImageTimes) uniqueImageProgress = uniqueImageProgress == null
                        ? time : Math.max(uniqueImageProgress, time);
                lastImageArrivalClockUs = arrivalClockUs;
                frames.computeIfAbsent(time, ignored -> new ArrayList<>()).add(new PendingFrame(event.frame(), detection));
            }
        } else if (event.sweep() != null) {
            lateReason = lateRadarReason(event);
            if (lateReason != null) {
                late = event.sweep();
            } else {
                radarProgress = Math.max(radarProgress, time);
                if (orderedLane) radarOrderedProgress = radarOrderedProgress == null
                        ? time : Math.max(radarOrderedProgress, time);
                lastRadarArrivalClockUs = arrivalClockUs;
                sweeps.putIfAbsent(time, event.sweep());
            }
        } else {
            throw new IllegalArgumentException("Handle clip boundaries before event alignment");
        }
        advanceWatermark();
        return new Result(drain(watermark), late, lateReason);
    }

    boolean isLateRadar(NavInputEvent event) {
        return lateRadarReason(event) != null;
    }

    private LateReason lateRadarReason(NavInputEvent event) {
        if (event.emittedAtUs() - event.eventTimeUs() >= config.lateRadarUs) return LateReason.PLAYBACK_DELAY;
        return event.eventTimeUs() <= watermark ? LateReason.EVENT_TIME_WATERMARK : null;
    }

    /** Deterministic idle tick for offline replay. */
    public List<PairedFrame> onIdle() {
        if (!arrivalClockInitialized) updateArrivalClock(clipStartUs, false);
        long next = Math.addExact(arrivalClockUs, config.idleUs);
        updateArrivalClock(next, false);
        maxEmittedAtUs = Math.max(maxEmittedAtUs, next);
        advanceWatermark();
        return drain(watermark);
    }

    /** Runtime idle tick; processing clock is separate from media event-time. */
    public List<PairedFrame> onIdle(long processingArrivalClockUs) {
        updateArrivalClock(processingArrivalClockUs, true);
        advanceWatermark();
        return drain(watermark);
    }

    /** Deterministic finish for offline replay. */
    public List<PairedFrame> finish(long emittedAtUs) {
        updateArrivalClock(emittedAtUs, false);
        maxEmittedAtUs = Math.max(maxEmittedAtUs, emittedAtUs);
        return drain(Long.MAX_VALUE);
    }

    /** Runtime finish; serialized/output timestamps retain the media-emission clock. */
    public List<PairedFrame> finish(long emittedAtUs, long processingArrivalClockUs) {
        updateArrivalClock(processingArrivalClockUs, true);
        maxEmittedAtUs = Math.max(maxEmittedAtUs, emittedAtUs);
        return drain(Long.MAX_VALUE);
    }

    private void updateArrivalClock(long value, boolean processingClock) {
        if (!arrivalClockInitialized) {
            arrivalClockOriginUs = processingClock ? value : clipStartUs;
            arrivalClockUs = processingClock ? value : Math.max(clipStartUs, value);
            arrivalClockInitialized = true;
            return;
        }
        arrivalClockUs = Math.max(arrivalClockUs, value);
    }

    private void advanceWatermark() {
        // Bounded Kafka lanes carry explicit end markers. Transport or operator backpressure
        // can pause either lane while older media records remain in flight.
        boolean imageIdle = !explicitInputEnd && isIdle(lastImageArrivalClockUs);
        boolean radarIdle = !explicitInputEnd && isIdle(lastRadarArrivalClockUs);
        if (imageIdle && radarIdle) {
            // Close observations buffered before the idle period, while allowing a resumed source to advance.
            long maximum = Math.max(imageProgress, radarProgress);
            if (maximum != Long.MIN_VALUE) watermark = Math.max(watermark, maximum + config.pairingWindowUs);
            return;
        }
        long imageWatermark = imageIdle ? Long.MAX_VALUE : sourceWatermark(imageProgress, imageOrderedProgress);
        long radarWatermark = radarIdle ? Long.MAX_VALUE : sourceWatermark(radarProgress, radarOrderedProgress);
        watermark = Math.max(watermark, Math.min(imageWatermark, radarWatermark));
    }

    private boolean isIdle(long lastArrivalClockUs) {
        if (!arrivalClockInitialized || arrivalClockOriginUs == Long.MIN_VALUE) return false;
        long reference = lastArrivalClockUs == Long.MIN_VALUE ? arrivalClockOriginUs : lastArrivalClockUs;
        return arrivalClockUs - reference >= config.idleUs;
    }

    private long sourceWatermark(long progress, Long orderedProgress) {
        long fallback = progress == Long.MIN_VALUE ? Long.MIN_VALUE : progress - config.outOfOrderUs;
        // The bounded producer certifies nondecreasing per-topic event times. Keep
        // the current timestamp open to admit equal-time records from the same lane.
        if (orderedProgress == null || orderedProgress == Long.MIN_VALUE) return fallback;
        return Math.max(fallback, orderedProgress - 1);
    }

    private List<PairedFrame> drain(long limit) {
        List<PairedFrame> result = new ArrayList<>();
        while (!frames.isEmpty() && canCloseFrame(frames.firstKey(), limit)) {
            var entry = frames.pollFirstEntry();
            long time = entry.getKey();
            RadarSweepEvent nearest = nearest(time);
            entry.getValue().sort(Comparator.comparingInt(p -> p.frame.frameIndex()));
            int previousIndex = Integer.MIN_VALUE;
            for (PendingFrame pending : entry.getValue()) {
                if (pending.frame.frameIndex() != previousIndex) {
                    result.add(new PairedFrame(pending.frame, pending.detection, nearest,
                            maxEmittedAtUs == Long.MIN_VALUE ? pending.frame.emittedAtUs() : maxEmittedAtUs));
                    previousIndex = pending.frame.frameIndex();
                }
            }
            lastClosedFrame = time;
        }
        if (limit != Long.MIN_VALUE) {
            long earliestOpen = frames.isEmpty() ? limit - config.pairingWindowUs :
                    Math.min(frames.firstKey(), limit - config.pairingWindowUs);
            sweeps.headMap(earliestOpen - config.pairingWindowUs, false).clear();
        }
        return result;
    }

    private boolean canCloseFrame(long time, long limit) {
        if (time + config.pairingWindowUs <= limit) return true;
        // Once the image lane passes this timestamp, all of its equal-time frames are known.
        // The first ordered sweep at or after the frame bounds the distance of every future sweep.
        boolean imageComplete = imageOrderedProgress != null && imageOrderedProgress > time
                || uniqueImageProgress != null && uniqueImageProgress >= time;
        return imageComplete && radarOrderedProgress != null && radarOrderedProgress >= time;
    }

    private RadarSweepEvent nearest(long time) {
        Map.Entry<Long, RadarSweepEvent> before = sweeps.floorEntry(time), after = sweeps.ceilingEntry(time);
        long beforeDistance = before == null ? Long.MAX_VALUE : time - before.getKey();
        long afterDistance = after == null ? Long.MAX_VALUE : after.getKey() - time;
        if (Math.min(beforeDistance, afterDistance) > config.pairingWindowUs) return null;
        return beforeDistance <= afterDistance ? before.getValue() : after.getValue();
    }

    private void readObject(ObjectInputStream input) throws IOException, ClassNotFoundException {
        input.defaultReadObject();
        // Processing clocks are node-local and must be rebased after Flink restores state.
        arrivalClockUs = Long.MIN_VALUE;
        arrivalClockOriginUs = Long.MIN_VALUE;
        arrivalClockInitialized = false;
        lastImageArrivalClockUs = Long.MIN_VALUE;
        lastRadarArrivalClockUs = Long.MIN_VALUE;
    }
}