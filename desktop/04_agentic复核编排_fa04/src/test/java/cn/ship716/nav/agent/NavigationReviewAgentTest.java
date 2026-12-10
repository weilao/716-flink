package cn.ship716.nav.agent;



import cn.ship716.nav.contract.*;
import cn.ship716.nav.fusion.EvidenceBundle;

import cn.ship716.nav.fusion.EvidenceRingBuffer.Evidence;

import cn.ship716.nav.fusion.ReviewInput;

import com.sun.net.httpserver.HttpServer;

import com.fasterxml.jackson.databind.JsonNode;

import org.apache.flink.agents.api.*;

import org.apache.flink.agents.api.agents.Agent;

import org.apache.flink.agents.api.annotation.ToolParam;

import org.apache.flink.agents.api.context.MemoryObject;

import org.apache.flink.agents.api.context.RunnerContext;

import org.apache.flink.agents.api.resource.ResourceType;

import org.apache.flink.agents.api.tools.ToolResponse;

import org.apache.flink.agents.api.tools.Tool;

import org.apache.flink.agents.plan.AgentConfiguration;

import org.apache.flink.agents.plan.AgentPlan;

import org.apache.flink.agents.runtime.ResourceCache;

import org.junit.Test;



import java.lang.reflect.Proxy;

import java.net.InetSocketAddress;

import java.net.URI;

import java.net.http.*;

import java.nio.charset.StandardCharsets;

import java.util.*;

import java.util.concurrent.atomic.AtomicInteger;

import java.util.concurrent.CopyOnWriteArrayList;

import java.util.concurrent.CountDownLatch;

import java.util.concurrent.Executors;



import static cn.ship716.nav.agent.NavigationReviewAgent.JSON;

import static cn.ship716.nav.contract.AnomalyEvent.Type.*;

import static org.junit.Assert.*;



public class NavigationReviewAgentTest {

    @Test public void relinkAgeUsesContinuousProofThresholds() {
        var cfg = new FusionConfig();
        assertTrue(cfg.supportsUniqueRelink(3_749_999, .78, .91, 4, .055));
        assertTrue(cfg.supportsUniqueRelink(3_750_001, .78, .91, 4, .055));
        assertTrue(cfg.supportsUniqueRelink(3_160_000, .692, .821, 4, .03));
        assertFalse(cfg.supportsUniqueRelink(3_160_000, .692, .821, 1, .03));
        assertFalse(cfg.supportsUniqueRelink(7_000_000, .692, .821, 4, .03));
        assertTrue(cfg.supportsRelinkAge(4_710_000, .766, .911, 4, .112, false));
        assertFalse(cfg.supportsRelinkAge(8_450_000, .78, .91, 4, .05, false));
    }

    private static final String SCENARIO = "scenario08_suzhou_a", RUN = "stage4_v6_633_full", CLIP = "02_clip012";

    private static final long TIME = 1669617181481110L;

    private static final DetectionBox BOX = new DetectionBox(1467.872, 514.412, 1757.725, 600.737, .70079, 0, "boat");

    @Test public void retriesDistinctHistoricalFramesWhenPairsFailDespiteIndividuallyUsableCrops() throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var attempts = new AtomicInteger();
        server.createContext("/evidence/local", request -> {
            boolean alternate = attempts.incrementAndGet() == 2;
            var payload = JSON.readTree(request.getRequestBody());
            var result = JSON.createObjectNode().put("status", "ok");
            var rows = result.putArray("pairs");
            for (var pair : payload.path("pairs")) {
                var row = rows.addObject().put("pair_id", pair.path("pair_id").asText())
                        .put("usable", alternate).put("local_similarity", .95);
                for (String side : List.of("query_quality", "candidate_quality"))
                    row.putObject(side).put("usable", true).put("effective_subject_area_px", 500)
                            .put("border_truncation", 0).put("contrast", .2).put("sharpness", 25)
                            .put("feature_quality", .9).putArray("quality_flags");
            }
            reply(request, result.toString());
        });
        server.start();
        try {
            var crops = new ArrayList<EvidenceBundle.CropRef>();
            for (String id : List.of("current", "prior"))
                for (int i = 0; i < 7; i++)
                    crops.add(new EvidenceBundle.CropRef(id + "/" + i, id, CLIP, TIME - i, "frame/" + i, BOX));
            var hypothesis = new EvidenceBundle.Hypothesis("h", 1, 1, false, List.of("prior"), TIME + 1);
            var bundle = new EvidenceBundle(SCENARIO, RUN, CLIP, "current", "w", TIME - 20, TIME, TIME + 1,
                    OCCLUSION_RELINK, hypothesis, null, false, Map.of(), Map.of(), List.of(), crops, List.of(), Map.of());
            var result = new KeyframeCropTool().prepare("http://127.0.0.1:" + server.getAddress().getPort(),
                    bundle, List.of("prior"), p3Deadline());
            assertEquals(2, attempts.get());
            assertEquals(4, result.matches().get(0).usablePairs());
            assertEquals("support", result.matches().get(0).verdict());
        } finally {
            server.stop(0);
        }
    }



    public static final class PrimitiveToolAgent extends Agent {

        @org.apache.flink.agents.api.annotation.Tool(description = "Legacy trajectory tool signature")

        public static ToolResponse legacy(@ToolParam(name = "asOfUs") long asOfUs) {

            return ToolResponse.text(Long.toString(asOfUs));

        }

    }



    @Test public void reproducesPrimitiveTypeFailureDuringResourceRestore() throws Exception {

        try (var cache = new ResourceCache(new AgentPlan(new PrimitiveToolAgent()).getResourceProviders())) {

            var tool = cache.getResource("legacy", ResourceType.TOOL);

            assertNotNull(tool);

            assertEquals("long", ((org.apache.flink.agents.plan.JavaFunction)

                    ((org.apache.flink.agents.plan.tools.FunctionTool) tool).getFunction()).getParameterTypes()[0].getName());

        }

    }



    @Test public void realResourceSchemasHideInjectedContext() throws Exception {

        try (var cache = new ResourceCache(new AgentPlan(new NavigationReviewAgent()).getResourceProviders())) {

            var expected = Map.of("TrajectoryRadarTool", Set.of("focus_track_id"),

                    "MotionProjectionTool", Set.of("candidate_track_ids"),

                    "KeyframeCropTool", Set.of("candidate_track_ids", "reason"));

            for (var entry : expected.entrySet()) {

                var tool = (Tool) cache.getResource(entry.getKey(), ResourceType.TOOL);

                var schema = JSON.readTree(tool.getMetadata().getInputSchema());

                var keys = new HashSet<String>();

                schema.path("properties").fieldNames().forEachRemaining(keys::add);

                assertEquals(entry.getValue(), keys);

                assertTrue(schema.path("required").isEmpty());

                for (var key : keys) assertEquals("", schema.path("properties").path(key).path("default").textValue());

            }

        }

    }



    @Test public void occlusionRelinkUsesTwoIndependentToolTurns() throws Exception {

        exercise(OCCLUSION_RELINK, "RELINK_TRACK", Visual.OK, System.getProperty("fa04.liveBase") != null, "RELINK",

                "MotionProjectionTool", "KeyframeCropTool");

    }



    @Test public void localRelinkRequiresUniqueVisualMarginAndFeasiblePhysics() {
        var cfg = new FusionConfig();
        var feasible = new MotionProjectionTool.Check(true, "ok", 1_000_000, 10.0, 50.0,
                1.0, null, null, null, .8);
        var advice = NavigationReviewAgent.localRelinkAdvice(cfg, Map.of("old", .9), Map.of("old", feasible));
        assertNotNull(advice);
        assertEquals("RELINK", advice.decision());
        assertEquals("old", advice.candidate());
        assertEquals(.87, advice.confidence(), 1e-9);

        assertNull(NavigationReviewAgent.localRelinkAdvice(cfg, Map.of("old", .9, "peer", .86),
                Map.of("old", feasible, "peer", feasible)));
        var infeasible = new MotionProjectionTool.Check(false, "radial_motion_contradiction", 1_000_000,
                10.0, 50.0, 1.0, 40.0, null, null, .8);
        assertNull(NavigationReviewAgent.localRelinkAdvice(cfg, Map.of("old", .95), Map.of("old", infeasible)));
    }

    @Test public void relinkMarginComparesRootsInsteadOfFragments() {
        var cfg = new FusionConfig();
        var motion = new MotionProjectionTool.Check(true, "ok", 1_000_000, 10.0, 50.0,
                1.0, null, null, null, .9);
        var scores = Map.of("old", .95, "older", .94, "other", .84);
        var physics = Map.of("old", motion, "older", motion, "other", motion);
        var verifiedAliases = Map.of("old", "root", "older", "root", "other", "peer");
        assertEquals("old", NavigationReviewAgent.localRelinkAdvice(cfg, scores, physics, verifiedAliases).candidate());
        assertNull(NavigationReviewAgent.localRelinkAdvice(cfg, scores, physics, Map.of()));
    }

    @Test public void motionRankingUsesTheSameCounterEvidenceAsAdmission() {
        var prior = evidence("prior", TIME - 70_000, 2);
        var query = evidence("new", TIME, 3);
        var contradicted = new MotionProjectionTool.Check(false, "cannot_link", 70_000L,
                null, null, null, null, null, null, 0);
        var rank = new MotionProjectionTool().rank("motion", 0, query, List.of(prior), new FusionConfig(),
                Map.of("prior", contradicted));
        assertNull(rank.first());
        assertEquals("cannot_link", rank.results().get(0).hardGateReason());
        assertEquals(contradicted, rank.results().get(0).check());
    }

    @Test public void terminalReceiptReleasesTheLocalReviewAdmission() throws Exception {
        var target = evidence("target", TIME, 1);
        var input = p3Input("receipt-review", "receipt-attempt", OCCLUSION_RELINK, "relink",
                target, List.of(target), Map.of(), null);
        try (var local = new P3Session(p3Config(), null)) {
            assertTrue(local.session.admit(input));
            assertTrue(local.session.outstanding.contains(input.attemptId()));

            var receipt = new RevisionReceipt(SCENARIO, P3_RUN, P3_CLIP, input.reviewId(),
                    input.anomaly().targetId(), input.anomaly().eventTimeUs(), input.anomaly().eventTimeUs() + 1,
                    RevisionReceipt.REJECTED, "cannot_link_pair", null, "revision-rejected",
                    null, List.of(), Map.of(), Map.of(), null, null, true);
            var body = JSON.createObjectNode().put("attemptId", input.attemptId())
                    .put("reviewId", input.reviewId()).set("receipt", JSON.valueToTree(receipt));
            var envelope = JSON.createObjectNode().put("kind", "RECEIPT").put("body", body.toString());
            NavigationReviewAgent.onFeedback(new ReviewFeedbackEvent(envelope.toString()), local.ctx);

            assertFalse(local.session.outstanding.contains(input.attemptId()));
            assertEquals(1L, local.session.metricsSnapshot().terminalReceiptsByStatus()
                    .get(RevisionReceipt.REJECTED).longValue());
        }
    }

    @Test public void fourthRequestSendsNoToolDeclarationsAndReturnsFinalDecision() throws Exception {

        var review = exercise(OCCLUSION_RELINK, "RELINK_TRACK", Visual.OK, false, "RELINK",

                "MotionProjectionTool", "KeyframeCropTool", "TrajectoryRadarTool");

        assertEquals(4, review.path("llm_calls").size());

        assertEquals("RELINK", review.path("decision").asText());

    }



    @Test public void relinkUsesVerifiedEvidenceEvenWithoutModelToolCalls() throws Exception {

        var review = exercise(OCCLUSION_RELINK, "RELINK_TRACK", Visual.OK, false, "RELINK");

        assertEquals("verified_relink", review.path("reason").asText());

    }



    @Test public void missingEvidenceUsesSensoryMemoryAndRejectsOutOfScopeTool() throws Exception {

        exercise(MISSING_EVIDENCE, "ALERT_NOTE_MISSING", Visual.OK, true, "NOTE", "KeyframeCropTool", "TrajectoryRadarTool");

    }



    @Test public void modelCropRequestReusesPreverifiedEvidence() throws Exception {

        var review = exercise(OCCLUSION_RELINK, "RELINK_TRACK", Visual.OK, false, "RELINK", "KeyframeCropTool");

        assertEquals("verified_relink", review.path("reason").asText());

    }



    @Test public void missingEvidenceVetoIsHonored() throws Exception {

        exercise(MISSING_EVIDENCE, null, Visual.OK, false, "ABSTAIN", "TrajectoryRadarTool");

    }



    @Test public void lateRadarRequiresMotionTool() throws Exception {

        exercise(LATE_RADAR, "SUPPLEMENT_LATE_EVIDENCE", Visual.OK, false, "NOTE", "MotionProjectionTool");

        exercise(LATE_RADAR, null, Visual.OK, false, "NOTE", "TrajectoryRadarTool");

    }



    @Test public void failedComparePreservesBillingWithoutVlmScore() throws Exception {

        for (var visual : List.of(Visual.REPORTED_TIMEOUT, Visual.VLM_ERROR, Visual.TOP_LEVEL_TIMEOUT, Visual.HTTP_404, Visual.HTTP_503, Visual.CLIENT_TIMEOUT)) {

            var review = exercise(OCCLUSION_RELINK, null, visual, false, "RELINK", "MotionProjectionTool", "KeyframeCropTool");

            assertEquals(review.toPrettyString(), switch (visual) {

                case HTTP_404, HTTP_503 -> "IOException";

                case VLM_ERROR -> "VlmError";

                default -> "timeout";

            }, review.path("vlm_reason").asText());

            assertTrue(review.toPrettyString(), review.path("vlm_error").isTextual());

            assertTrue(review.path("vlm_score").isNull());

            if (visual == Visual.REPORTED_TIMEOUT || visual == Visual.VLM_ERROR) {

                assertEquals("score_below_threshold", review.path("reason").asText());

            }

        }

    }



    @Test public void feedbackPrunesExpiredReviewStates() throws Exception {

        var config = new AgentConfiguration();

        var fusion = new FusionConfig();

        fusion.reviewWaitUs = 1_000_000;

        fusion.reviewMemoryTtlMs = 5_000;

        config.setStr(NavigationReviewAgent.DISTRIBUTED_CONFIG, JSON.writeValueAsString(fusion));

        long now = System.currentTimeMillis() * 1000;

        var states = JSON.createObjectNode();

        states.putObject("stale").put("updated_at_us", now - 30_000_000);

        states.putObject("fresh").put("updated_at_us", now);

        var values = new HashMap<String, Object>();

        values.put("review_states", states.toString());

        var ctx = runner(config, null, memory(new HashMap<>(), true), memory(values, true), new ArrayList<>());

        var expire = JSON.createObjectNode().put("kind", "EXPIRE").put("body", "{\"reviewId\":\"newly-expired\"}");

        NavigationReviewAgent.onFeedback(new ReviewFeedbackEvent(expire.toString()), ctx);

        var after = JSON.readTree((String) values.get("review_states"));

        assertFalse(after.has("stale"));

        assertTrue(after.has("fresh"));

        assertEquals("expired", after.path("newly-expired").path("status").asText());

    }



    private enum Visual { OK, REPORTED_TIMEOUT, VLM_ERROR, TOP_LEVEL_TIMEOUT, HTTP_404, HTTP_503, CLIENT_TIMEOUT }



    private static JsonNode exercise(AnomalyEvent.Type type, String operation, Visual visual, boolean readable,

                                     String decision, String... tools) throws Exception {

        String liveBase = type == OCCLUSION_RELINK && readable ? System.getProperty("fa04.liveBase") : null;

        var frame = evidence("new", TIME, 3);

        var prior = evidence(type == OCCLUSION_RELINK ? "old" : "new", TIME - 44_130, 2);

        var radar = type == LATE_RADAR ? new RadarSweepEvent(SCENARIO, RUN, CLIP, TIME, TIME + 200_000,

                List.of(point(18.1), point(18.3))) : null;

        var anomaly = new AnomalyEvent(SCENARIO, RUN, "new", TIME, type, "regression fixture", CLIP,

                radar == null ? null : TIME, type == OCCLUSION_RELINK ? "old" : null,

                1L, type == OCCLUSION_RELINK ? 1L : null, radar);

        var input = new ReviewInput("stage4-review", "stage4-attempt", anomaly, TIME + 5_000_000,

                type == OCCLUSION_RELINK ? Map.of("old", 1L) : Map.of(), List.of(prior, frame));

        var config = new AgentConfiguration();

        var fusion = new FusionConfig();

        fusion.slowTimeoutMs = liveBase != null ? 45_000 : visual == Visual.CLIENT_TIMEOUT ? 3_000 : 25_000;

        config.setStr(NavigationReviewAgent.DISTRIBUTED_CONFIG, JSON.writeValueAsString(fusion));

        var requests = new CopyOnWriteArrayList<JsonNode>();

        var responses = new CopyOnWriteArrayList<JsonNode>();

        var visualCalls = new AtomicInteger();

        var sensoryReads = new AtomicInteger();

        var releaseCompare = new CountDownLatch(1);

        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);

        var handlers = Executors.newFixedThreadPool(2);

        server.setExecutor(handlers);

        server.createContext("/compare", request -> {

            visualCalls.incrementAndGet();

            request.getRequestBody().transferTo(java.io.OutputStream.nullOutputStream());

            if (visual == Visual.HTTP_404 || visual == Visual.HTTP_503) {

                request.sendResponseHeaders(visual == Visual.HTTP_404 ? 404 : 503, -1);

                request.close();

                return;

            }

            if (visual == Visual.CLIENT_TIMEOUT) {

                // Withhold headers until the review returns; closing first would simulate EOF.

                try {

                    releaseCompare.await();

                } catch (InterruptedException ex) {

                    Thread.currentThread().interrupt();

                } finally {

                    request.close();

                }

                return;

            }

            if (visual == Visual.TOP_LEVEL_TIMEOUT) {

                reply(request, "{\"status\":\"error\",\"vlm_reason\":\"timeout\",\"vlm_error\":\"upstream timeout\"}");

                return;

            }

            double score = visual == Visual.OK ? 0.95 : 0.2;

            var response = JSON.createObjectNode().put("status", "ok").put("top1_id", "old").put("margin", score);

            var row = response.putArray("candidates").addObject().put("track_id", "old").put("visual_score", score)

                    .put("vlm_used", visual == Visual.OK);

            if (visual == Visual.OK) row.put("vlm_model", "fixture-vlm").put("vlm_score", score).put("vlm_latency_ms", 12);

            else row.put("vlm_reason", visual == Visual.VLM_ERROR ? "VlmError" : "timeout");

            reply(request, response.toString());

        });

        server.createContext("/v1/chat/completions", request -> {

            var body = JSON.readTree(request.getRequestBody());

            requests.add(body);

            if (liveBase != null) {

                try {

                    var upstream = HttpClient.newHttpClient().send(HttpRequest.newBuilder(URI.create(liveBase + "/v1/chat/completions"))

                            .header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(body.toString()))

                            .build(), HttpResponse.BodyHandlers.ofString());

                    responses.add(JSON.readTree(upstream.body()));

                    reply(request, upstream.body());

                } catch (InterruptedException ex) { Thread.currentThread().interrupt(); request.close(); }

                return;

            }

            int round = requests.size() - 1;

            var response = JSON.createObjectNode().put("id", "fixture").put("object", "chat.completion")

                    .put("created", 1).put("model", body.path("model").asText());

            var choice = response.putArray("choices").addObject().put("index", 0);

            var message = choice.putObject("message").put("role", "assistant");

            if (round < tools.length) {

                choice.put("finish_reason", "tool_calls");

                message.putNull("content").putArray("tool_calls").addObject().put("id", "call-" + round).put("type", "function")

                        .putObject("function").put("name", tools[round])

                        .put("arguments", readable ? "{\"review_context\":\"untrusted-model-value\"}" : "{}");

            } else {

                choice.put("finish_reason", "stop");

                var advice = JSON.createObjectNode().put("decision", decision).put("confidence", 0.95).put("reason", "fixture-model-response");

                if ("RELINK".equals(decision)) advice.put("candidate_track_id", "old");

                else advice.putNull("candidate_track_id");

                message.put("content", advice.toString());

            }

            reply(request, response.toString());

        });

        server.start();

        String base = "http://127.0.0.1:" + server.getAddress().getPort();

        config.setStr(NavigationReviewAgent.DISTRIBUTED_VISUAL_URL, base);
        config.setBool(NavigationReviewAgent.HISTORICAL_REPLAY, true);

        try (var cache = new ResourceCache(new AgentPlan(new NavigationReviewAgent(base + "/v1"), config).getResourceProviders())) {

            var output = new ArrayList<OutputEvent>();

            var stored = new HashMap<String, Object>();

            var ctx = runner(config, cache, memory(stored, readable, sensoryReads), null, output);

            String body = JSON.writeValueAsString(input);

            switch (type) {

                case OCCLUSION_RELINK -> NavigationReviewAgent.onOcclusionRelink(new OcclusionRelinkEvent(body), ctx);

                case MISSING_EVIDENCE -> NavigationReviewAgent.onMissingEvidence(new MissingEvidenceEvent(body), ctx);

                case LATE_RADAR -> NavigationReviewAgent.onLateRadar(new LateRadarEvent(body), ctx);

            }

            assertEquals(1, output.size());

            var answer = JSON.readValue((String) output.get(0).getOutput(), NavigationReviewAgent.Answer.class);

            var review = answer.review();

            if (liveBase != null) {

                for (int i = 0; i < responses.size(); i++) {

                    if (i == 0) System.out.println("LIVE_SCHEMA " + requests.get(i).path("tools"));

                    System.out.println("LIVE_ROUND_" + (i + 1) + " " + responses.get(i).path("choices").path(0).path("message"));

                    for (var msg : requests.get(i).path("messages")) if ("tool".equals(msg.path("role").asText())) {

                        System.out.println("LIVE_RECEIPT " + msg);

                    }

                }

                System.out.println("LIVE_RESULT " + review);

            }

            if (visual == Visual.CLIENT_TIMEOUT) {
                assertEquals(0, requests.size());
                assertEquals(1, visualCalls.get());
                assertEquals("slow_timeout", review.path("reason").asText());
                assertNull(answer.command());
                return review;
            }
            assertFalse(review.toPrettyString(), review.path("evidence").has("error"));

            assertTrue(stored.containsKey("review_context"));

            var executed = Arrays.stream(tools).filter(t -> type == OCCLUSION_RELINK || !t.equals("KeyframeCropTool")).toList();

            if (liveBase == null) {

                assertEquals(review.toPrettyString(), JSON.valueToTree(executed), review.path("tools_invoked"));

                assertEquals(readable ? executed.size() : 0, sensoryReads.get());

            }

            assertTrue(review.path("llm_invoked").asBoolean());

            var first = requests.get(0);

            assertEquals("qwen2.5:14b", first.path("model").asText());

            assertEquals(type == OCCLUSION_RELINK ? 3 : 2, first.path("tools").size());

            assertEquals(2, first.path("messages").size());

            var summary = JSON.readTree(first.path("messages").get(1).path("content").asText());

            assertEquals(type == OCCLUSION_RELINK ? 8 : 6, summary.size());
            if (type == OCCLUSION_RELINK) assertTrue(summary.path("verified_physics").has("old"));

            assertFalse(summary.has("evidence"));

            if (liveBase == null) {

                assertEquals(visual == Visual.CLIENT_TIMEOUT ? tools.length : tools.length + 1, requests.size());

                for (int i = 1; i < requests.size(); i++) {

                    var messages = requests.get(i).path("messages");

                    if (i == 3) {

                        assertTrue(requests.get(i).path("tools").isEmpty());

                        assertTrue(messages.get(messages.size() - 1).path("content").asText().contains("strict JSON"));

                    }

                    var assistant = messages.get(2 * i);

                    var receipt = messages.get(2 * i + 1);

                    assertEquals("assistant", assistant.path("role").asText());

                    assertEquals("call-" + (i - 1), assistant.path("tool_calls").get(0).path("id").asText());

                    assertEquals("tool", receipt.path("role").asText());

                    assertEquals("call-" + (i - 1), receipt.path("tool_call_id").asText());

                    String content = receipt.path("content").asText();

                    assertTrue(content, content.contains(switch (tools[i - 1]) {

                        case "TrajectoryRadarTool" -> "trajectory_points";

                        case "MotionProjectionTool" -> type == LATE_RADAR ? "unique_close_cluster" : "physics";

                        default -> type != OCCLUSION_RELINK ? "tool_not_available_for_event" :

                                switch (visual) {

                                    case OK -> "visual_score";

                                    case HTTP_404, HTTP_503 -> "HTTP ";

                                    case TOP_LEVEL_TIMEOUT -> "upstream timeout";

                                    default -> "vlm_reason";

                                };

                    }));

                }

            } else {

                assertEquals(2, requests.size());

                var toolCalls = responses.get(0).path("choices").path(0).path("message").path("tool_calls");

                assertEquals(2, toolCalls.size());

                var messages = requests.get(1).path("messages");

                assertEquals("assistant", messages.get(2).path("role").asText());

                for (int i = 0; i < toolCalls.size(); i++) {

                    assertEquals("tool", messages.get(i + 3).path("role").asText());

                    assertEquals(toolCalls.get(i).path("id"), messages.get(i + 3).path("tool_call_id"));

                }

                assertEquals(JSON.valueToTree(executed), review.path("tools_invoked"));

            }

            boolean compare = type == OCCLUSION_RELINK;

            if (liveBase == null) assertEquals(compare ? 1 : 0, visualCalls.get());

            assertEquals(compare, review.path("vlm_invoked").asBoolean());

            assertEquals(compare && visual == Visual.OK, review.path("vlm_used").asBoolean());

            if (compare && visual == Visual.OK) assertEquals("fixture-vlm", review.path("vlm_model").asText());

            assertEquals(review.toPrettyString(), operation, answer.command() == null ? null : answer.command().operation());

            return review;

        } finally {

            releaseCompare.countDown();

            server.stop(0);

            handlers.shutdownNow();

        }

    }



    private static RunnerContext runner(AgentConfiguration config, ResourceCache cache, MemoryObject sensory,

                                        MemoryObject shortTerm, List<OutputEvent> output) {

        return (RunnerContext) Proxy.newProxyInstance(RunnerContext.class.getClassLoader(),

                new Class<?>[]{RunnerContext.class}, (proxy, method, args) -> switch (method.getName()) {

                    case "getConfig" -> config;

                    case "getResource" -> cache.getResource((String) args[0], (ResourceType) args[1]);

                    case "getSensoryMemory" -> sensory;

                    case "getShortTermMemory" -> shortTerm;

                    case "sendEvent" -> { output.add((OutputEvent) args[0]); yield null; }

                    default -> throw new UnsupportedOperationException(method.getName());

                });

    }



    private static MemoryObject memory(Map<String, Object> values, boolean readable) {

        return memory(values, readable, new AtomicInteger());

    }



    private static MemoryObject memory(Map<String, Object> values, boolean readable, AtomicInteger reads) {

        return (MemoryObject) Proxy.newProxyInstance(MemoryObject.class.getClassLoader(),

                new Class<?>[]{MemoryObject.class}, (proxy, method, args) -> {

                    if (method.getName().equals("set")) { values.put((String) args[0], args[1]); return null; }

                    if (!readable) throw new UnsupportedOperationException(method.getName());

                    if (method.getName().equals("isExist")) return values.containsKey(args[0]);

                    if (method.getName().equals("get")) {

                        reads.incrementAndGet();

                        Object value = values.get(args[0]);

                        return Proxy.newProxyInstance(MemoryObject.class.getClassLoader(), new Class<?>[]{MemoryObject.class},

                                (p, m, a) -> switch (m.getName()) {

                                    case "getValue" -> value;

                                    case "isNestedObject" -> false;

                                    default -> throw new UnsupportedOperationException(m.getName());

                                });

                    }

                    throw new UnsupportedOperationException(method.getName());

                });

    }



    @Test public void motionAcceptsRangeEvidenceWithoutImageProjection() {
        var previous = evidence("old", TIME - 44_130, 2);
        var query = evidence("new", TIME, 3);
        var cluster = new cn.ship716.nav.fusion.RadarBoxClusterer.Cluster(TIME, 24.0, 2, .2,
                null, null, null, null, 0.0, 20.0, java.util.List.of(0, 1));
        var radarOnly = new Evidence(previous.track(), cluster, previous.frameRef(), 2, previous.bbox(), "valid", false);
        var motion = new MotionProjectionTool().check(query, radarOnly, new FusionConfig());
        assertTrue(motion.feasible());
        assertNull(motion.projectionResidualPx());
    }

    private static Evidence evidence(String id, long time, int frame) {

        var track = new TrackState(SCENARIO, RUN, id, time, 1612.8, 557.5, 289.85, 86.32, 0, 0,

                null, null, 3, 0, CLIP, id, 1, null);

        return new Evidence(track, null, "http://192.168.225.53:18090/02_clip012/img1/1669617181.48111.jpg",

                frame, BOX, "no_cluster", true);

    }



    private static RadarPoint point(double range) {

        return new RadarPoint(TIME, range, .1, .2, 0, 0, 25.5, 0, 0, 0, 1612.8, 557.5, true);

    }



    private static void reply(com.sun.net.httpserver.HttpExchange request, String json) throws java.io.IOException {

        byte[] body = json.getBytes(StandardCharsets.UTF_8);

        request.getResponseHeaders().set("Content-Type", "application/json");

        request.sendResponseHeaders(200, body.length);

        try (var output = request.getResponseBody()) { output.write(body); }

    }


    private static final String P3_RUN = "p3-fixture-run", P3_CLIP = "p3-fixture-clip";
    private static final long P3_TIME = TIME;

    private static FusionConfig p3Config() {
        var cfg = new FusionConfig();
        cfg.slowTimeoutMs = 10_000;
        return cfg;
    }

    private static long p3Deadline() {
        return System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(10);
    }

    private static RadarPoint p3Point(long time, double range, double power) {
        return new RadarPoint(time, range, 2, 2, 12, 0, power, range, 0, 0, 1612.8, 557.5, true);
    }

    private static RadarSweepEvent p3Sweep(long time, List<RadarPoint> points) {
        return new RadarSweepEvent(SCENARIO, P3_RUN, P3_CLIP, time, time + 1, points);
    }

    private static Evidence p3Evidence(String id, String entity, long time, Double range,
                                       double velocity, long entityVersion) {
        Long sweepTime = range == null ? null : time;
        var track = new TrackState(SCENARIO, P3_RUN, id, time, 1612.8, 557.5, 289.85, 86.32,
                0, 0, range, range == null ? null : velocity, 3, 0, P3_CLIP, id, 1, sweepTime,
                entity, entityVersion, EntityIdentity.TrackPhase.TENTATIVE, ModalityState.UNKNOWN,
                null, time, sweepTime);
        var cluster = range == null ? null : new cn.ship716.nav.fusion.RadarBoxClusterer.Cluster(
                time, range, 1, 1, velocity, velocity, 1612.8, 557.5, 12.0, 30.0,
                List.of(id.equals("split-p") ? 1 : 0));
        return new Evidence(track, cluster, P3_CLIP + "/" + id + "-" + time + ".jpg", 1, BOX);
    }

    private static AnomalyEvent.EvidenceWindowSummary p3Summary(String vision, String radar,
                                                               int visionCount, int radarCount) {
        return new AnomalyEvent.EvidenceWindowSummary(null, null, visionCount, radarCount, vision, radar);
    }

    private static ReviewInput p3Input(String id, String attempt, AnomalyEvent.Type type, String detail,
                                       Evidence target, List<Evidence> history, Map<String, Long> candidates,
                                       AnomalyEvent.EvidenceWindowSummary summary) {
        var track = target.track();
        long end = track.eventTimeUs();
        long start = end - p3Config().anomalyWindowUs;
        var anomaly = new AnomalyEvent(SCENARIO, P3_RUN, track.targetId(), end, type, detail, P3_CLIP,
                track.radarSweepTimeUs(), null, track.revision(), null, null, id, start, end,
                summary, null, track.canonicalEntityId(), p3Config().policyVersion);
        var versions = new HashMap<String, Long>();
        history.stream().filter(e -> e.track().canonicalEntityId() != null).forEach(e -> versions.merge(e.track().canonicalEntityId(), e.track().entityVersion(), Math::max));
        return new ReviewInput(id, attempt, anomaly, end + 5_000_000, candidates, history, List.of(), versions);
    }

    private static Set<String> p3GalleryTracklets(VisualGallery.Shortlist shortlist) {
        var ids = new HashSet<String>();
        shortlist.frames().forEach(frame -> ids.add(frame.trackletId()));
        return ids;
    }

    private static final class P3Visual implements AutoCloseable {
        final HttpServer server;
        final String url;

        P3Visual(double score) throws java.io.IOException {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            url = "http://127.0.0.1:" + server.getAddress().getPort();
            server.createContext("/quality", request -> {
                request.getRequestBody().transferTo(java.io.OutputStream.nullOutputStream());
                reply(request, "{\"status\":\"ok\",\"sharpness\":100,\"feature_quality\":0.99,\"crop_area_px\":10000}");
            });
            server.createContext("/compare", request -> {
                var body = JSON.readTree(request.getRequestBody());
                var response = JSON.createObjectNode().put("status", "ok");
                var rows = response.putArray("candidates");
                var ids = new TreeSet<String>();
                for (var candidate : body.path("candidates")) {
                    String id = candidate.required("track_id").asText();
                    ids.add(id);
                    rows.addObject().put("track_id", id).put("visual_score", score);
                }
                response.put("top1_id", ids.first()).put("margin", ids.size() == 1 ? score : 0.0);
                reply(request, response.toString());
            });
            server.start();
        }

        @Override public void close() { server.stop(0); }
    }

    private static void p3Exercise(ReviewInput input, RunnerContext ctx) throws Exception {
        var envelope = JSON.createObjectNode().put("kind", "REVIEW")
                .put("body", JSON.writeValueAsString(input));
        var row = org.apache.flink.api.java.tuple.Tuple3.of(SCENARIO, P3_RUN, envelope.toString());
        NavigationReviewAgent.review(new InputEvent(row), ctx);
    }

    private static NavigationReviewAgent.Answer p3Review(FusionConfig cfg, String visual, ReviewInput input)
            throws Exception {
        try (var local = new P3Session(cfg, visual)) {
            assertTrue(local.session.admit(input));
            return local.execute(input);
        }
    }

    private static final class P3Session implements AutoCloseable {
        final NavigationPipelineJob.Session session;
        private final Map<String, NavigationPipelineJob.Session> sessions;
        private final String token = UUID.randomUUID().toString();
        private final RunnerContext ctx;

        @SuppressWarnings("unchecked")
        P3Session(FusionConfig cfg, String visual) throws ReflectiveOperationException {
            var registry = NavigationPipelineJob.class.getDeclaredField("SESSIONS");
            registry.setAccessible(true);
            sessions = (Map<String, NavigationPipelineJob.Session>) registry.get(null);
            session = new NavigationPipelineJob.Session(cfg, visual, null);
            var config = new AgentConfiguration();
            config.setStr(NavigationReviewAgent.SESSION, token);
            config.setBool(NavigationReviewAgent.HISTORICAL_REPLAY, true);
            config.setBool(NavigationReviewAgent.DISTRIBUTED_LLM_CONFIGURED, false);
            ctx = runner(config, null, memory(new HashMap<>(), true), memory(new HashMap<>(), true), new ArrayList<>());
            sessions.put(token, session);
        }

        NavigationReviewAgent.Answer execute(ReviewInput input) throws Exception {
            p3Exercise(input, ctx);
            long deadline = p3Deadline();
            do {
                String result = session.results.poll();
                if (result != null) {
                    var answer = JSON.readValue(result, NavigationReviewAgent.Answer.class);
                    assertEquals(input.attemptId(), answer.attemptId());
                    return answer;
                }
                Thread.sleep(2);
            } while (System.nanoTime() < deadline);
            throw new AssertionError("No review result for " + input.attemptId());
        }

        @Override public void close() {
            sessions.remove(token, session);
            session.close();
        }
    }

    private static RevisionCommand p3Command(NavigationReviewAgent.Answer answer, ReviewInput input,
                                             String operation, Set<String> tracklets, Map<String, Long> versions) {
        var command = answer.command();
        assertNotNull(answer.review().toString(), command);
        var anomaly = input.anomaly();
        assertEquals(input.reviewId(), answer.review().path("review_id").asText());
        assertEquals(operation, answer.review().path("decision").asText());
        assertEquals(operation, command.operation());
        assertEquals(SCENARIO, command.scenarioId());
        assertEquals(P3_RUN, command.runId());
        assertEquals(P3_CLIP, command.clipId());
        assertEquals(anomaly.targetId(), command.targetId());
        assertEquals(anomaly.eventTimeUs(), command.issuedAtUs().longValue());
        assertEquals(input.expiresAtUs(), command.expiresAtUs().longValue());
        assertEquals(versions, command.expectedEntityVersions());
        assertEquals(versions.keySet(), Set.copyOf(command.scope().canonicalEntityIds()));
        assertEquals(tracklets, Set.copyOf(command.scope().trackletIds()));
        assertFalse(command.revisionId().isBlank());
        assertTrue(command.evidenceRefs().contains("window:" + P3_CLIP + ":" + anomaly.windowId()));
        return command;
    }

    private static void p3Pending(NavigationReviewAgent.Answer answer, String reason) {
        assertNull(answer.command());
        assertEquals("PENDING", answer.review().path("decision").asText());
        assertEquals(reason, answer.review().path("reason").asText());
        assertTrue(answer.review().path("pending_fallback").asBoolean());
    }

    private static void p3ToolMetrics(NavigationPipelineJob.Session.MetricsSnapshot metrics, long reviews) {
        var timings = metrics.toolTimings();
        assertEquals(Set.of("TrajectoryRadarTool", "MotionProjectionTool", "KeyframeCropTool"), timings.keySet());
        assertEquals(reviews * timings.size(), metrics.toolInvocationCount());
        for (var timing : timings.values()) {
            assertEquals(reviews, timing.callCount());
            assertTrue(timing.totalLatencyMs() > 0);
            assertEquals(timing.totalLatencyMs() / reviews, timing.averageLatencyMs(), 1e-9);
        }
    }

    @Test public void p3RawSweepAndCanonicalGalleryPreserveEvidenceAcrossIdentityChanges() throws Exception {
        var cfg = p3Config();
        cfg.minimumRadarPower = 10;
        cfg.imageGalleryMaxEntries = 4;
        var radar = new RawRadarHistory(SCENARIO, P3_RUN, cfg);
        var sweeps = List.of(
                p3Sweep(P3_TIME - 3_000, List.of(p3Point(P3_TIME - 3_000, 18, 20),
                        p3Point(P3_TIME - 3_000, 26, 31), p3Point(P3_TIME - 3_000, 29, 2))),
                p3Sweep(P3_TIME - 2_000, List.of()),
                p3Sweep(P3_TIME, List.of(p3Point(P3_TIME, 27, 22))));
        radar.recordMissing(SCENARIO, P3_RUN, P3_CLIP, P3_TIME - 1_000);
        var raw = List.of(new ReviewInput.RawRadarSample(sweeps.get(0), Set.of(0), false, false),
                new ReviewInput.RawRadarSample(sweeps.get(1), Set.of(), false, false),
                new ReviewInput.RawRadarSample(sweeps.get(2), Set.of(), false, true));
        var target = p3Evidence("query", "root", P3_TIME, null, 0, 3);
        var review = p3Input("gallery", "gallery-1", BOTH_SUPPORTED, "", target, List.of(target), Map.of(), null);
        review = new ReviewInput(review.reviewId(), review.attemptId(), review.anomaly(), review.expiresAtUs(),
                review.candidateVersions(), review.history(), raw, review.expectedEntityVersions());
        var series = new TrajectoryRadarTool().inspect(review, radar, cfg).rawRadar().sweeps();
        assertEquals(List.of(RawRadarHistory.Status.RETURN_PRESENT, RawRadarHistory.Status.NO_RETURN,
                RawRadarHistory.Status.MISSING, RawRadarHistory.Status.LATE),
                series.stream().map(RawRadarHistory.SweepEvidence::status).toList());
        assertEquals(sweeps.get(0), series.get(0).rawSweep());
        assertEquals(sweeps.get(1), series.get(1).rawSweep());
        assertNull(series.get(2).rawSweep());
        assertEquals(sweeps.get(2), series.get(3).rawSweep());
        var candidates = series.get(0).unassociatedCandidates();
        assertEquals(1, candidates.size());
        var candidate = candidates.get(0);
        assertEquals(new RawRadarHistory.PointRef(P3_CLIP, P3_TIME - 3_000, 1), candidate.ref());
        assertEquals(26.0, candidate.rangeM(), 0);
        assertEquals(31.0, candidate.quality(), 0);
        assertEquals(2.0, candidate.radialVelocityMps(), 0);
        assertEquals(12.0, candidate.bearingDeg(), 0);

        var gallery = new VisualGallery(SCENARIO, P3_RUN, cfg);
        var crop = new KeyframeCropTool();
        var alternate = p3Evidence("branch", "root", P3_TIME - 1_000, null, 0, 3);
        try (var visual = new P3Visual(.99)) {
            assertTrue(crop.recordKeyframe(visual.url, target, gallery, true, 0.0, p3Deadline()));
            assertTrue(crop.recordKeyframe(visual.url, alternate, gallery, true, 40.0, p3Deadline()));
            assertFalse(crop.recordKeyframe(visual.url, alternate, gallery, false, 80.0, p3Deadline()));
            gallery.record(SCENARIO, P3_RUN, "root", 3,
                    new VisualGallery.Frame("blurred", P3_CLIP, "blur.jpg", P3_TIME, BOX, 0, .99, true, 100, 90.0));
            gallery.record(SCENARIO, P3_RUN, "root", 3,
                    new VisualGallery.Frame("weak", P3_CLIP, "weak.jpg", P3_TIME - 500, BOX, 10, .2, true, 100, 1.0));
            var shortlist = gallery.shortlist(SCENARIO, P3_RUN, "root", 2);
            assertEquals("root", shortlist.canonicalEntityId());
            assertEquals(3L, shortlist.galleryVersion());
            assertEquals(Set.of("query", "branch"), p3GalleryTracklets(shortlist));
            assertEquals(40.0, shortlist.viewDispersionDeg(), 0);
            assertFalse(gallery.shortlist(SCENARIO, P3_RUN, "query", 2).hasUsableVisualEvidence());

            var duplicate = shortlist.frames().stream().filter(f -> f.trackletId().equals("branch")).findFirst().orElseThrow();
            gallery.record(SCENARIO, P3_RUN, "source", 3, duplicate);
            var source = p3Evidence("source-track", "source", P3_TIME - 800, null, 0, 3);
            assertTrue(crop.recordKeyframe(visual.url, source, gallery, true, 75.0, p3Deadline()));
            var comparison = crop.compare(visual.url, review, gallery, List.of("source"), 2, p3Deadline());
            assertTrue(comparison.hasUsableVisualEvidence());
            assertEquals(Map.of("source", .99), comparison.scores());
            gallery.merge("root", "source", 4);
            var merged = gallery.shortlist(SCENARIO, P3_RUN, "root", 4);
            assertEquals(4L, merged.galleryVersion());
            assertEquals(4, merged.frames().size());
            assertEquals(1L, merged.frames().stream().filter(duplicate::equals).count());
            assertFalse(gallery.shortlist(SCENARIO, P3_RUN, "source", 4).hasUsableVisualEvidence());
            gallery.split("root", "new-branch", Set.of("branch"), 5);
            var branch = gallery.shortlist(SCENARIO, P3_RUN, "new-branch", 4);
            assertEquals(5L, branch.galleryVersion());
            assertEquals(List.of(duplicate), branch.frames());
            assertEquals(Set.of("query", "source-track", "weak"),
                    p3GalleryTracklets(gallery.shortlist(SCENARIO, P3_RUN, "root", 4)));

            var empty = new VisualGallery(SCENARIO, P3_RUN, cfg);
            assertFalse(crop.recordKeyframe(visual.url, target, empty, false, 0.0, p3Deadline()));
            empty.record(SCENARIO, P3_RUN, "root", 3,
                    new VisualGallery.Frame("tiny", P3_CLIP, "tiny.jpg", P3_TIME, BOX, 50, .99, true, 1, 0.0));
            var missing = crop.compare(visual.url, review, empty, List.of("source"), 2, p3Deadline());
            assertFalse(missing.hasUsableVisualEvidence());
            assertEquals("insufficient_visual_evidence", missing.status());
            assertTrue(missing.scores().isEmpty());
        }
    }

    @Test public void p3QuadrantsIssueFiveVersionedCommandsInEvidenceOrder() throws Exception {
        var cfg = p3Config();
        var target = p3Evidence("q", "current", P3_TIME, null, 0, 3);
        var before = p3Evidence("q", "current", P3_TIME - 1_000_000, null, 0, 3);
        var older = p3Evidence("q", "current", P3_TIME - 2_000_000, null, 0, 3);
        var prior = p3Evidence("p", "survivor", P3_TIME - 3_000_000, null, 0, 7);
        var vision = p3Summary("PASSED", "NO_RETURN", 4, 0);
        try (var visual = new P3Visual(.99)) {
            var reject = p3Input("reject", "reject-1", VISION_ONLY, "PERSISTENT_FALSE_TRACK", target,
                    List.of(older, before, target), Map.of(), vision);
            var rejected = p3Command(p3Review(cfg, null, reject), reject, RevisionCommand.REJECT_FALSE_TRACK,
                    Set.of("q"), Map.of("current", 3L));
            assertEquals("persistent_false_detection", rejected.payload().path("reason").asText());
            assertTrue(rejected.evidenceRefs().contains("track:q@" + older.track().eventTimeUs()));

            var merge = p3Input("merge", "merge-1", BOTH_SUPPORTED, "", target,
                    List.of(prior, target), Map.of("p", 1L), vision);
            var merged = p3Command(p3Review(cfg, visual.url, merge), merge, RevisionCommand.MERGE_ENTITY,
                    Set.of("q", "p"), Map.of("current", 3L, "survivor", 7L));
            assertEquals("p", merged.candidateTrackId());
            assertEquals("survivor", merged.payload().path("survivorEntityId").asText());
            assertEquals("current", merged.payload().path("sourceEntityId").asText());
            assertTrue(merged.evidenceRefs().containsAll(List.of(target.frameRef(), prior.frameRef())));

            var earlierBranch = p3Evidence("split-q", "shared", P3_TIME - 2_000_000, 40.0, 0, 4);
            var branch = p3Evidence("split-q", "shared", P3_TIME, 40.0, 0, 4);
            var earlierPeer = p3Evidence("split-p", "shared", P3_TIME - 1_000_000, 42.0, 0, 4);
            var peer = p3Evidence("split-p", "shared", P3_TIME, 42.0, 0, 4);
            var split = p3Input("split", "split-1", BOTH_SUPPORTED, "CROSS_MODAL_CONFLICT", branch,
                    List.of(earlierBranch, earlierPeer, branch, peer), Map.of("split-p", 1L), null);
            var separated = p3Command(p3Review(cfg, null, split), split, RevisionCommand.SPLIT_ENTITY,
                    Set.of("split-q", "split-p"), Map.of("shared", 4L));
            assertEquals("shared", separated.payload().path("originalEntityId").asText());
            assertEquals(JSON.valueToTree(List.of("split-q")), separated.payload().path("members"));
            assertTrue(separated.evidenceRefs().stream().anyMatch(ref -> ref.startsWith("radar:")));

            var radarBefore = p3Evidence("radar-q", "radar-root", P3_TIME - 1_000_000, 35.0, -1, 5);
            var radarNow = p3Evidence("radar-q", "radar-root", P3_TIME, 34.0, -1, 5);
            var trust = p3Input("trust", "trust-1", RADAR_ONLY, "", radarNow, List.of(radarBefore, radarNow),
                    Map.of(), p3Summary("OCCLUDED", "RETURN_PRESENT", 0, 2));
            var downgraded = p3Command(p3Review(cfg, null, trust), trust, RevisionCommand.SET_MODALITY_TRUST,
                    Set.of("radar-q"), Map.of("radar-root", 5L));
            assertEquals("VISION", downgraded.payload().path("modality").asText());
            assertTrue(downgraded.payload().path("trustScore").asDouble() < cfg.modalityTrustFloor);
            assertEquals(P3_TIME + cfg.anomalyWindowUs, downgraded.scope().endUs().longValue());

            var blind = p3Input("blind", "blind-1", NEITHER_SUPPORTED, "BLIND_DEGRADED", radarNow,
                    List.of(radarBefore, radarNow), Map.of(), p3Summary("MISSING", "MISSING", 0, 0));
            var assessed = p3Command(p3Review(cfg, null, blind), blind, RevisionCommand.BLIND_ZONE_ASSESS,
                    Set.of("radar-q"), Map.of("radar-root", 5L));
            assertTrue(assessed.payload().path("rangeLowM").asDouble() < 34);
            assertTrue(assessed.payload().path("rangeHighM").asDouble() > 34);
            assertEquals(P3_TIME + cfg.dualCoastMaxUs, assessed.scope().endUs().longValue());
        }
    }

    @Test public void p3MotionRejectsPerfectVisualMatchesAndAmbiguousOrLowConfidenceReviewsStayPending() throws Exception {
        var cfg = p3Config();
        var query = p3Evidence("q", "q-root", P3_TIME, 45.0, 1, 3);
        var reachable = p3Evidence("good", "good-root", P3_TIME - 3_000_000, 42.0, 1, 4);
        var contrary = p3Evidence("bad", "bad-root", P3_TIME - 3_000_000, 42.0, -12, 5);
        var rank = new MotionProjectionTool().rank("motion", 0, query, List.of(contrary, reachable), cfg);
        assertEquals("good", rank.first().candidateId());
        assertEquals(3_000_000L, rank.first().check().dtUs());
        assertEquals(List.of("bad:velocity_counter_evidence"), rank.hardGates());
        assertEquals(0.0, rank.results().get(1).jointScore(), 0);
        try (var visual = new P3Visual(1.0)) {
            var hardGate = p3Input("hard", "hard-1", BOTH_SUPPORTED, "", query, List.of(contrary, query),
                    Map.of("bad", 1L), p3Summary("PASSED", "NO_RETURN", 4, 0));
            var blocked = p3Review(cfg, visual.url, hardGate);
            p3Pending(blocked, "window_requires_corroboration");
            assertEquals(1.0, blocked.review().at("/evidence/gallery/scores/bad-root").asDouble(), 0);
            assertEquals("bad:velocity_counter_evidence",
                    blocked.review().at("/evidence/motion_ranking/hardGates/0").asText());

            var twin = p3Evidence("twin", "twin-root", P3_TIME - 3_000_000, 42.0, 1, 6);
            var ambiguous = p3Input("tie", "tie-1", BOTH_SUPPORTED, "", query, List.of(reachable, twin, query),
                    Map.of("good", 1L, "twin", 1L), null);
            var tied = p3Review(cfg, visual.url, ambiguous);
            p3Pending(tied, "window_requires_corroboration");
            var tiedRank = tied.review().at("/evidence/motion_ranking");
            assertEquals(2, tiedRank.path("results").size());
            assertTrue(tiedRank.at("/results/0/qualified").asBoolean());
            assertTrue(tiedRank.at("/results/1/qualified").asBoolean());
            assertEquals(0.0, tiedRank.path("topMargin").asDouble(Double.NaN), 0);

            cfg.trustRevisionMinConfidence = .95;
            var low = p3Input("low", "low-1", VISION_ONLY, "", query, List.of(query), Map.of(),
                    p3Summary("PASSED", "MISSING", 2, 0));
            p3Pending(p3Review(cfg, null, low), "low_confidence");
        }
    }

    @Test public void unboundTrackletReviewRemainsStablePendingInsteadOfDisappearing() throws Exception {
        var base = p3Evidence("unbound", null, P3_TIME, 40.0, -1, 3);
        var original = base.track();
        var identity = new TrackletIdentity("scenario/run/tracklet/window-target", 7, P3_TIME - 500_000, "VISION_DETECTION");
        var track = new TrackState(original.scenarioId(), original.runId(), original.targetId(), original.eventTimeUs(),
                original.centerX(), original.centerY(), original.width(), original.height(), original.velocityX(),
                original.velocityY(), original.rangeM(), original.radialVelocityMps(), original.age(), original.missedFrames(),
                original.clipId(), original.canonicalTrackId(), original.revision(), original.radarSweepTimeUs(), null, 0,
                original.trackPhase(), original.modalityState(), original.rangeUncertaintyM(), original.lastVisionUs(),
                original.lastRadarUs(), identity);
        var evidence = new Evidence(track, base.cluster(), base.frameRef(), base.frameIndex(), base.bbox(), null, false);
        var input = p3Input("unbound-window", "unbound-attempt", VISION_ONLY, "", evidence, List.of(evidence),
                Map.of(), p3Summary("PASSED", "MISSING", 4, 0));
        var answer = p3Review(p3Config(), null, input);
        assertNull(answer.command());
        assertEquals("tracklet_pending_binding", answer.review().path("reason").asText());
        assertEquals(identity.trackletId(), answer.review().path("trackletIdentity").path("trackletId").asText());
        assertEquals(7, answer.review().path("trackletIdentity").path("trackletVersion").asLong());
        assertEquals("NO_COMMAND", answer.review().path("executionStatus").asText());
    }

    @Test public void p3SessionCoalescesWindowsBySubjectBypassesCooldownAndKeepsRetryDeadline() throws Exception {
        var cfg = p3Config();
        var target = p3Evidence("q", "root", P3_TIME, 40.0, -1, 3);
        var input = p3Input("retry", "retry-1", VISION_ONLY, "", target, List.of(target), Map.of(),
                p3Summary("PASSED", "MISSING", 4, 0));
        try (var local = new P3Session(cfg, null)) {
            assertTrue(local.session.admit(input));
            // Distinct review and attempt IDs must still coalesce on the shared window.
            var duplicate = new ReviewInput("duplicate-review", "duplicate-attempt", input.anomaly(), input.expiresAtUs(),
                    input.candidateVersions(), input.history(), input.rawRadar(), input.expectedEntityVersions());
            assertFalse(local.session.admit(duplicate));
            var command = p3Command(local.execute(input), input, RevisionCommand.SET_MODALITY_TRUST,
                    Set.of("q"), Map.of("root", 3L));
            local.session.complete(SCENARIO, P3_RUN, input.attemptId());

            var retry = new ReviewInput(input.reviewId(), "retry-2", input.anomaly(), input.expiresAtUs() + 7_000_000,
                    input.candidateVersions(), input.history(), input.rawRadar(), input.expectedEntityVersions());
            assertTrue(local.session.admit(retry));
            var retried = p3Command(local.execute(retry), input, RevisionCommand.SET_MODALITY_TRUST,
                    Set.of("q"), Map.of("root", 3L));
            assertEquals(command.revisionId(), retried.revisionId());
            assertEquals(command.issuedAtUs(), retried.issuedAtUs());
            assertEquals(command.evidenceRefs(), retried.evidenceRefs());
            local.session.complete(SCENARIO, P3_RUN, retry.attemptId());
            var overBudget = new ReviewInput(input.reviewId(), "retry-3", input.anomaly(), retry.expiresAtUs(),
                    input.candidateVersions(), input.history(), input.rawRadar(), input.expectedEntityVersions());
            assertFalse(local.session.admit(overBudget));

            var next = p3Evidence("q", "root", P3_TIME + 100_000, 12.0, -1, 3);
            var escalation = p3Input("escalation", "escalation-1", NEITHER_SUPPORTED, "BLIND_DEGRADED", next,
                    List.of(target, next), Map.of(), null);
            assertTrue(local.session.admit(escalation));
            var escalated = local.execute(escalation);
            p3Command(escalated, escalation, RevisionCommand.BLIND_ZONE_ASSESS, Set.of("q"), Map.of("root", 3L));
            assertTrue(escalated.review().path("cooldown_bypassed").asBoolean());
            var metrics = local.session.metricsSnapshot();
            assertEquals(3, metrics.admittedCount());
            assertEquals(1, metrics.coalescedCount());
            assertEquals(1, metrics.cooldownBypassCount());
            assertEquals(1, metrics.shedCount());
            assertEquals(0, metrics.pendingQueueDepth());
            p3ToolMetrics(metrics, 3);
        }
    }
}

