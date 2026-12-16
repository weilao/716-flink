package cn.ship716.nav.cluster;

import cn.ship716.nav.contract.CameraMotionEstimate;
import cn.ship716.nav.contract.ImageFrameEvent;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.util.HexFormat;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.runtime.state.FunctionInitializationContext;

/** Kept by the detector, after admission and successful inference. The upstream
 * sampler cannot know which of its requests were later rejected by CameraMap. */
public final class LiveMotionReference {
    private static final ObjectMapper JSON = new ObjectMapper();
    private final ListState<String> state;
    private ObjectNode last;
    private Path media, cache;
    private String model;
    private boolean cold;
    private Counter requested, returned, valid, unavailable, restored;

    public LiveMotionReference(FunctionInitializationContext context) throws Exception {
        this(context.getOperatorStateStore().getListState(
                new ListStateDescriptor<>("live-last-successful-camera-v1", String.class)), context.isRestored());
    }

    LiveMotionReference(ListState<String> state, boolean restore) throws Exception {
        this.state = state;
        if (restore) {
            for (String text : state.get()) {
                var ref = (ObjectNode) JSON.readTree(text);
                if (last == null || ref.required("eventTimeUs").asLong() > last.required("eventTimeUs").asLong())
                    last = ref;
            }
        }
    }

    public void snapshot() throws Exception {
        state.clear();
        if (last != null) state.add(last.toString());
    }

    public void open(ObjectNode cfg, Path liveRoot, MetricGroup metrics) {
        media = liveRoot;
        model = cfg.required("cameraDetectorSha256").asText();
        requested = metrics.counter("liveMotionRequested");
        returned = metrics.counter("liveMotionReturned");
        valid = metrics.counter("liveMotionAccepted");
        unavailable = metrics.counter("liveMotionReferenceUnavailable");
        restored = metrics.counter("liveMotionReferenceRestored");
        if (last != null && (!model.equals(last.path("model").asText())
                || !cfg.required("runId").asText().equals(last.path("runId").asText()))) last = null;
        cold = last != null;
        // Hot starts need only Python's in-process recent cache. Reuse its existing
        // on-disk mask protocol for the first pair after a TaskManager replacement.
        String configured = cfg.path("liveMotionCacheDirectory").asText("");
        if (!cold && configured.isBlank()) return;
        try {
            Path project = Path.of(cfg.required("moduleDir").asText()).toRealPath().getParent();
            Path directory = configured.isBlank() ? project.resolve("tmp/live-motion-boxes")
                    : Path.of(configured).toAbsolutePath().normalize();
            if (!directory.startsWith(project) || directory.equals(project)) throw new IOException("Cache outside job");
            // Check each existing ancestor before creating children (including when
            // a task's tmp directory has been supplied as a symbolic link).
            Path current = project;
            for (Path segment : project.relativize(directory)) {
                current = current.resolve(segment);
                if (Files.isSymbolicLink(current)) throw new IOException("Unsafe camera cache");
                Files.createDirectories(current);
            }
            directory = directory.toRealPath();
            if (!directory.startsWith(project) || !Files.isDirectory(directory)) throw new IOException("Invalid cache");
            cache = directory;
            cfg.put("liveMotionCacheDirectory", directory.toString());
        } catch (IOException e) {
            cfg.remove("liveMotionCacheDirectory");
            if (cold) unavailable.inc();
            last = null;
        }
    }

    /** Rebuild the native mask cache for a checked snapshot image without rerunning YOLO. */
    private boolean restore(Path path) throws Exception {
        String digest = last.required("sha256").asText();
        if (cache == null || !Files.isRegularFile(path) || Files.isSymbolicLink(path)
                || !digest.equals(HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                        .digest(Files.readAllBytes(path))))) return false;
        int index = last.required("frameIndex").asInt();
        var mask = JSON.createArrayNode().add(index).add(digest).add(model).add(last.required("boxes"));
        Path temp = Files.createTempFile(cache, ".restore-", ".tmp");
        try {
            Files.write(temp, JSON.writeValueAsBytes(mask));
            Files.move(temp, cache.resolve(Integer.toString(Math.floorMod(index, 256))),
                    StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(temp);
        }
        restored.inc();
        return true;
    }

    public void pair(ObjectNode request, ImageFrameEvent frame, boolean first) throws Exception {
        if (first) last = null;
        if (last == null) return;
        int previous = last.required("frameIndex").asInt();
        long previousUs = last.required("eventTimeUs").asLong();
        if (!frame.clipId().equals(last.path("clipId").asText()) ||
                !frame.runId().equals(last.path("runId").asText()) ||
                !LiveSamplingQuality.pairMotion(previous, previousUs, frame.frameIndex(), frame.eventTimeUs())) return;
        String digest = last.required("sha256").asText();
        if (!digest.matches("[0-9a-f]{64}")) return;
        Path path = media.resolve(digest + ".jpg");
        if (cold) {
            // Python publishes the current frame's mask before looking up the previous one.
            try {
                if ((frame.frameIndex()-previous)%256 == 0 || !restore(path)) { unavailable.inc(); return; }
            } catch (IOException failure) {
                unavailable.inc();
                return;
            }
        }
        request.putObject("previous").put("sha256",digest).put("path",path.toString())
                .put("frameIndex",previous).put("eventTimeUs",previousUs);
        requested.inc();
    }

    public CameraMotionEstimate finish(ObjectNode request, ImageFrameEvent frame, JsonNode result,
                                        CameraMotionEstimate estimate) {
        if (!"ok".equals(result.path("status").asText())) return null;
        if (estimate != null) returned.inc();
        boolean accepted = request.has("previous") && estimate != null && estimate.usable()
                && estimate.previousFrameIndex() == request.required("previous").required("frameIndex").asInt()
                && estimate.confidence() >= .35 && estimate.inlierFraction() >= .35 && estimate.residualPx() <= 12;
        if (accepted) valid.inc();
        last = JSON.createObjectNode().put("runId",frame.runId()).put("clipId",frame.clipId())
                .put("frameIndex",frame.frameIndex()).put("eventTimeUs",frame.eventTimeUs())
                .put("sha256",request.required("frame").required("sha256").asText()).put("model",model);
        var boxes = last.putArray("boxes");
        for (var b : result.required("boxes"))
            boxes.addArray().add(b.get(0)).add(b.get(1)).add(b.get(2)).add(b.get(3));
        cold = false;
        return accepted ? estimate : null;
    }
}
