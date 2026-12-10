package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.CameraMotionEstimate;
import cn.ship716.nav.contract.DetectionBox;
import cn.ship716.nav.contract.DetectionResult;
import cn.ship716.nav.contract.ImageFrameEvent;
import cn.ship716.nav.replay.NavInputEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.Serializable;
import java.io.UTFDataFormatException;
import java.util.ArrayList;
import java.util.Base64;

public record FastLaneEnvelope(long seq, NavInputEvent event, DetectionResult detection,
                               boolean orderedLane, boolean uniqueImageTimes) implements Serializable {
    public static final String PREFIX = "__FAST_ENVELOPE__:";
    private static final String LEGACY_IMAGE_PREFIX = "__FAST_IMAGE_V1__:";
    private static final String IMAGE_PREFIX = "__FAST_IMAGE_V2__:";

    public FastLaneEnvelope {
        if (seq < 0) throw new IllegalArgumentException("seq must be non-negative");
        if (event == null) throw new IllegalArgumentException("event is required");
    }
    public FastLaneEnvelope(long seq, NavInputEvent event, DetectionResult detection) {
        this(seq, event, detection, false, false);
    }
    public FastLaneEnvelope(long seq, NavInputEvent event, DetectionResult detection, boolean orderedLane) {
        this(seq, event, detection, orderedLane, false);
    }
    public static boolean isEnvelope(String value) {
        return value != null && (value.startsWith(IMAGE_PREFIX) || value.startsWith(LEGACY_IMAGE_PREFIX)
                || value.startsWith(PREFIX));
    }

    public static boolean isImageEnvelope(ObjectMapper mapper, String value) throws IOException {
        return value != null && (value.startsWith(IMAGE_PREFIX) || value.startsWith(LEGACY_IMAGE_PREFIX)
                || value.startsWith(PREFIX) && decode(mapper, value).event().frame() != null);
    }

    public static String encode(ObjectMapper mapper, FastLaneEnvelope envelope) throws IOException {
        if (envelope.event.frame() != null && envelope.event.sweep() == null && envelope.event.boundary() == null) {
            try {
                return encodeImage(envelope);
            } catch (UTFDataFormatException tooLongForBinaryField) {
                return PREFIX + mapper.writeValueAsString(envelope);
            }
        }
        return PREFIX + mapper.writeValueAsString(envelope);
    }

    public static FastLaneEnvelope decode(ObjectMapper mapper, String value) throws IOException {
        if (!isEnvelope(value)) throw new IllegalArgumentException("Not a fast-lane envelope");
        if (value.startsWith(IMAGE_PREFIX)) return decodeImage(value.substring(IMAGE_PREFIX.length()), true);
        if (value.startsWith(LEGACY_IMAGE_PREFIX)) {
            return decodeImage(value.substring(LEGACY_IMAGE_PREFIX.length()), false);
        }
        return mapper.readValue(value.substring(PREFIX.length()), FastLaneEnvelope.class);
    }

    public FastLaneEnvelope withDetection(DetectionResult result) {
        return new FastLaneEnvelope(seq, event, result, orderedLane, uniqueImageTimes);
    }

    private static String encodeImage(FastLaneEnvelope envelope) throws IOException {
        var bytes = new ByteArrayOutputStream(256);
        try (var out = new DataOutputStream(bytes)) {
            var frame = envelope.event.frame();
            out.writeLong(envelope.seq);
            out.writeBoolean(envelope.orderedLane);
            out.writeBoolean(envelope.uniqueImageTimes);
            out.writeBoolean(envelope.event.simulateDetectionTimeout());
            writeString(out, frame.scenarioId());
            writeString(out, frame.runId());
            writeString(out, frame.clipId());
            out.writeLong(frame.eventTimeUs());
            out.writeLong(frame.emittedAtUs());
            writeString(out, frame.frameRef());
            out.writeInt(frame.frameIndex());
            var detection = envelope.detection;
            out.writeBoolean(detection != null);
            if (detection != null) writeDetection(out, detection);
        }
        return IMAGE_PREFIX + Base64.getEncoder().encodeToString(bytes.toByteArray());
    }

    private static FastLaneEnvelope decodeImage(String body, boolean includesCameraMotion) throws IOException {
        try (var in = new DataInputStream(new ByteArrayInputStream(Base64.getDecoder().decode(body)))) {
            long seq = in.readLong();
            boolean ordered = in.readBoolean(), unique = in.readBoolean(), timeout = in.readBoolean();
            var frame = new ImageFrameEvent(readString(in), readString(in), readString(in), in.readLong(), in.readLong(),
                    readString(in), in.readInt());
            var detection = in.readBoolean() ? readDetection(in, includesCameraMotion) : null;
            if (in.available() != 0) throw new IOException("Trailing image envelope data");
            return new FastLaneEnvelope(seq, NavInputEvent.image(frame, timeout), detection, ordered, unique);
        } catch (IllegalArgumentException error) {
            throw new IOException("Invalid image envelope", error);
        }
    }

    private static void writeDetection(DataOutputStream out, DetectionResult detection) throws IOException {
        writeString(out, detection.scenarioId());
        writeString(out, detection.runId());
        out.writeLong(detection.eventTimeUs());
        out.writeLong(detection.emittedAtUs());
        out.writeDouble(detection.inferenceMs());
        writeString(out, detection.status());
        writeString(out, detection.backend());
        out.writeBoolean(detection.httpLatencyMs() != null);
        if (detection.httpLatencyMs() != null) out.writeDouble(detection.httpLatencyMs());
        out.writeInt(detection.boxes().size());
        for (var box : detection.boxes()) {
            out.writeDouble(box.x1());
            out.writeDouble(box.y1());
            out.writeDouble(box.x2());
            out.writeDouble(box.y2());
            out.writeDouble(box.confidence());
            out.writeInt(box.classId());
            writeString(out, box.className());
        }
        var motion = detection.cameraMotion();
        out.writeBoolean(motion != null);
        if (motion != null) {
            out.writeDouble(motion.dxPx());
            out.writeDouble(motion.dyPx());
            out.writeDouble(motion.confidence());
            out.writeDouble(motion.inlierFraction());
            out.writeDouble(motion.residualPx());
            out.writeInt(motion.imageWidth());
            out.writeInt(motion.imageHeight());
            out.writeInt(motion.previousFrameIndex());
        }
    }

    private static DetectionResult readDetection(DataInputStream in, boolean includesCameraMotion) throws IOException {
        String scenario = readString(in), run = readString(in);
        long eventTime = in.readLong(), emittedAt = in.readLong();
        double inference = in.readDouble();
        String status = readString(in), backend = readString(in);
        Double latency = in.readBoolean() ? in.readDouble() : null;
        int count = in.readInt();
        int minimumBoxBytes = 5 * Double.BYTES + Integer.BYTES + 1;
        if (count < 0 || count > in.available() / minimumBoxBytes) throw new IOException("Invalid detection box count");
        var boxes = new ArrayList<DetectionBox>(count);
        for (int i = 0; i < count; i++) {
            boxes.add(new DetectionBox(in.readDouble(), in.readDouble(), in.readDouble(), in.readDouble(),
                    in.readDouble(), in.readInt(), readString(in)));
        }
        CameraMotionEstimate motion = null;
        if (includesCameraMotion && in.readBoolean()) {
            motion = new CameraMotionEstimate(in.readDouble(), in.readDouble(), in.readDouble(),
                    in.readDouble(), in.readDouble(), in.readInt(), in.readInt(), in.readInt());
        }
        return new DetectionResult(scenario, run, eventTime, emittedAt, boxes, inference, status, backend, latency,
                motion);
    }

    private static void writeString(DataOutputStream out, String value) throws IOException {
        out.writeBoolean(value != null);
        if (value != null) out.writeUTF(value);
    }

    private static String readString(DataInputStream in) throws IOException {
        return in.readBoolean() ? in.readUTF() : null;
    }
}

