package cn.ship716.nav.cluster;

import cn.ship716.nav.contract.CameraMotionEstimate;
import cn.ship716.nav.contract.ImageFrameEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;

/** Real state payload and native cache protocol; no broker or resident detector required. */
public final class LiveMotionCheck {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final class State implements ListState<String> {
        final List<String> values = new ArrayList<>();
        public void clear() { values.clear(); }
        public void add(String value) { values.add(value); }
        public void addAll(List<String> data) { values.addAll(data); }
        public void update(List<String> data) { clear(); addAll(data); }
        public Iterable<String> get() { return values; }
    }
    private static void check(boolean ok, String message) {
        if (!ok) throw new AssertionError(message);
    }
    private static ImageFrameEvent frame(int i, long time) {
        return new ImageFrameEvent("scenario", "run", "clip", time, time, "image.jpg", i);
    }
    private static ObjectNode request(String digest) {
        var node = JSON.createObjectNode();
        node.putObject("frame").put("sha256", digest);
        return node;
    }
    private static void test(Path root) throws Exception {
        var modules = Files.createDirectory(root.resolve("job"));
        var media = Files.createDirectory(root.resolve("live-media"));
        var cfg = JSON.createObjectNode().put("runId","run").put("cameraDetectorSha256","model")
                .put("moduleDir", modules.toString());
        var metrics = new UnregisteredMetricsGroup();
        var state = new State();
        byte[] pixels = {1, 2, 3};
        String digest = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(pixels));
        Path photo = Files.write(media.resolve(digest + ".jpg"), pixels);
        var ref = new LiveMotionReference(state, false);
        ref.open(cfg, media, metrics);
        check(!cfg.has("liveMotionCacheDirectory"), "unneeded disk cache");
        var ok = JSON.createObjectNode().put("status", "ok");
        ok.putArray("boxes").addArray().add(2).add(3).add(7).add(9).add(.8).add(0).add("boat");
        ref.finish(request(digest), frame(7, 300_000), ok, null);
        ref.finish(request(digest), frame(10, 420_000), ok.deepCopy().put("status", "missing"), null);
        var next = request(digest);
        ref.pair(next, frame(13, 550_000), false);
        check(next.required("previous").required("frameIndex").asInt() == 7, "missing frame used as reference");
        ref.snapshot();
        check(state.values.size()==1 && !state.values.get(0).contains("image.jpg"), "snapshot metadata");
        for (int i=0; i<5; i++) {
            var fresh = new LiveMotionReference(state, true);
            fresh.open(cfg.deepCopy(), media, metrics);
            var pair = request(digest);
            var current = frame(14, 590_000);
            fresh.pair(pair, current, false);
            check(pair.required("previous").required("frameIndex").asInt()==7, "restored reference");
            var cache = JSON.readTree(Files.readAllBytes(root.resolve("tmp/live-motion-boxes/7")));
            check(cache.get(0).asInt()==7 && digest.equals(cache.get(1).asText()) && "model".equals(cache.get(2).asText())
                    && cache.get(3).toString().equals("[[2,3,7,9]]"), "mask cache schema");
            var estimate = new CameraMotionEstimate(3,4,i==1?.1:.9,i==2?.2:.8,i==3?13:3,1920,1080,i==4?10:7);
            check((fresh.finish(pair,current,ok,estimate)!=null)==(i==0), "quality check "+i);
        }
        for(int i=0; i<3; i++) {
            var fresh = new LiveMotionReference(state, true);
            fresh.open(cfg.deepCopy(), media, metrics);
            if (i==1) Files.write(photo,new byte[]{4});
            if (i==2) Files.delete(photo);
            var pair = request(digest);
            fresh.pair(pair,frame(14,i==0?800_001:590_000),false);
            check(!pair.has("previous"), "old, corrupt or absent reference");
        }
        var first = request(digest);
        ref.pair(first,frame(14,590_000),true);
        check(!first.has("previous"),"new clip inherited a reference");
    }
    public static void main(String[] args) throws Exception {
        Path root = Files.createTempDirectory("camera-motion-");
        try {
            test(root);
        } finally {
            try(var paths = Files.walk(root)) {
                for(Path path : paths.sorted(java.util.Comparator.reverseOrder()).toList())Files.delete(path);
            }
        }
        System.out.println("motion: reference selection, restore, stale/corrupt input and quality passed");
    }
}
