package cn.ship716.nav.agent;

import cn.ship716.nav.agent.KeyframeCropTool.Pair;
import cn.ship716.nav.contract.DetectionBox;
import cn.ship716.nav.fusion.EvidenceBundle.CropRef;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.List;
import java.util.Map;
import cn.ship716.nav.contract.FusionConfig;
import cn.ship716.nav.fusion.ReviewInput;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.util.concurrent.TimeUnit;

/** Run on the Session classpath. No camera, Kafka or model service needed. */
public final class LiveVisualCheck {
    private static final ObjectMapper JSON = new ObjectMapper();

    public static final class Endpoint implements AutoCloseable {
        private final HttpServer server;
        public volatile String verdict = "support";
        public volatile double confidence = .99;
        public final java.util.Map<String,String> responses = new java.util.concurrent.ConcurrentHashMap<>();
        public volatile int modelCalls;
        public volatile JsonNode lastPair;
        public Endpoint() throws Exception {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/", exchange -> {
                try (exchange) {
                    var req = JSON.readTree(exchange.getRequestBody());
                    var reply = JSON.createObjectNode().put("status", "ok");
                    switch (exchange.getRequestURI().getPath()) {
                        case "/evidence/local" -> {
                            var rows = reply.putArray("pairs");
                            for (var item : req.path("pairs"))
                                rows.add(observation(.73, .95).put("pair_id", item.path("pair_id").asText()));
                        }
                        case "/compare" -> {
                            if (!req.path("local_only").asBoolean()) throw new AssertionError("local path leaked");
                            var items = req.path("candidates");
                            var rows = reply.put("top1_id",items.get(0).path("track_id").asText())
                                    .put("margin",items.size()==1 ? .73 : 0).putArray("candidates");
                            for (var item : items)
                                rows.addObject().put("track_id",item.path("track_id").asText()).put("visual_score",.73);
                        }
                        case "/evidence/vlm" -> {
                            lastPair = req;
                            modelCalls++;
                            reply.removeAll();
                            var owner = req.at("/candidate/track_id").asText().split("/frame/")[0];
                            reply.put("verdict", responses.getOrDefault(owner,verdict)).put("confidence", confidence).put("reason", "fixture")
                                    .put("query_frame", req.at("/query/track_id").asText())
                                    .put("candidate_frame", req.at("/candidate/track_id").asText());
                            reply.putArray("visible_cues").add("hull_shape").add("paint_pattern");
                            reply.putArray("quality_flags");
                        }
                        default -> { exchange.sendResponseHeaders(404,-1); return; }
                    }
                    byte[] data = JSON.writeValueAsBytes(reply);
                    exchange.sendResponseHeaders(200,data.length);
                    exchange.getResponseBody().write(data);
                }
            });
            server.start();
        }
        public NavigationReviewAgent.Answer evaluate(ReviewInput input, FusionConfig config) {
            return evaluate(input,config,true);
        }
        public NavigationReviewAgent.Answer evaluate(ReviewInput input, FusionConfig config, boolean enabled) {
            return NavigationReviewAgent.evaluateDistributedRelink(input, config,
                    "http://127.0.0.1:" + server.getAddress().getPort(), enabled,
                    System.nanoTime() + TimeUnit.SECONDS.toNanos(10));
        }
        public void close() { server.stop(0); }
    }

    private static Pair pair(String id, String owner, double current, double historical) {
        return new Pair(id, ref(id + "/q", "new", 200, current), ref(id + "/c", owner, 100, historical));
    }

    private static CropRef ref(String id, String owner, long at, double confidence) {
        return new CropRef(id, owner, "clip", at, id + ".jpg", new DetectionBox(10, 12, 50, 40, confidence, 8, "boat"));
    }

    private static ObjectNode observation(double similarity, double quality) {
        var row = JSON.createObjectNode().put("usable", true).put("local_similarity", similarity);
        for (String side : List.of("query_quality", "candidate_quality")) {
            row.putObject(side).put("usable", true).put("feature_quality", quality)
                    .put("effective_subject_area_px", 1120).put("border_truncation", 0)
                    .put("sharpness", 95).put("contrast", .25).put("normalized_sharpness", .1)
                    .put("relative_edge_energy", 3).put("dark_fraction", 0).put("bright_fraction", 0)
                    .putArray("quality_flags");
        }
        return row;
    }

    public static void main(String[] args) {
        var weakHistory = pair("a", "old", .95, .35);
        var weakCurrent = pair("b", "old", .31, .97);
        var best = pair("c", "old", .90, .89);
        var reply = JSON.createObjectNode().put("verdict","support").put("confidence",.95)
                .put("query_frame",best.query().id()).put("candidate_frame",best.candidate().id())
                .put("reason","fixture");
        reply.putArray("visible_cues").add("hull_shape").add("paint_pattern");
        reply.putArray("quality_flags").add("blur").add("small_subject");
        for (String label : List.of("support","contradict")) {
            var value=Phase2ReviewService.checkVerdict(reply.put("verdict",label),best);
            if(!label.equals(value.path("verdict").asText()) || value.path("confidence").asDouble()!=.95
                    || Math.abs(NavigationReviewAgent.weightedConfidence(value)-.95*.85)>1e-8)
                throw new AssertionError("lost flagged verdict "+value);
        }
        if (!"uninformative".equals(Phase2ReviewService.checkVerdict(
                reply.put("query_frame","wrong"),best).path("verdict").asText()))
            throw new AssertionError("accepted another crop's verdict");
        var other = pair("d", "other", .99, .99);
        var pairs = List.of(weakHistory, weakCurrent, other, best);
        Map<String,JsonNode> rows = Map.of("a", observation(.99, .97), "b", observation(.9, .96),
                "c", observation(.55, .82), "d", observation(.98, .99));
        if (KeyframeCropTool.reviewPair("old", pairs, rows) != best)
            throw new AssertionError("must select the strongest pair within the shortlisted owner");
        ((ObjectNode) rows.get("c").path("candidate_quality")).put("border_truncation", .5);
        if (KeyframeCropTool.reviewPair("old", pairs, rows) != weakHistory)
            throw new AssertionError("ignored clipped historical image");
        ((ObjectNode) rows.get("a").path("query_quality")).put("sharpness", .1);
        ((ObjectNode) rows.get("b")).put("usable", false);
        if (KeyframeCropTool.reviewPair("old", pairs, rows) != null)
            throw new AssertionError("must abstain on unusable crops, never switch owners");
        System.out.println("LiveVisualCheck passed");
    }
}
