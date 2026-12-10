package cn.ship716.nav.agent;



import org.apache.flink.agents.api.chat.messages.*;

import org.junit.Test;
import cn.ship716.nav.contract.*;
import cn.ship716.nav.fusion.EvidenceRingBuffer.Evidence;
import cn.ship716.nav.fusion.RadarBoxClusterer.Cluster;
import cn.ship716.nav.fusion.ReviewInput;
import org.apache.flink.agents.api.InputEvent;
import org.apache.flink.api.java.tuple.Tuple3;

import static cn.ship716.nav.agent.NavigationReviewAgent.JSON;
import static cn.ship716.nav.contract.AnomalyEvent.Type.*;
import static cn.ship716.nav.contract.RevisionCommand.*;




import java.net.http.HttpTimeoutException;

import java.util.*;



import static org.junit.Assert.*;



public class ModelRouterTest {

    private static final com.fasterxml.jackson.databind.JsonNode SUMMARY = NavigationReviewAgent.JSON.createObjectNode().put("case", "test");

    private static final String RELINK = "{\"decision\":\"RELINK\",\"candidate_track_id\":\"A\",\"confidence\":0.9,\"reason\":\"matched\"}";

    private static final String NOTE = "{\"decision\":\"NOTE\",\"candidate_track_id\":null,\"confidence\":0.8,\"reason\":\"confirmed\"}";



    @Test public void primaryToolTurnSurvivesTimeoutFallback() {

        var attempts = new ArrayList<String>();

        var toolCall = new ToolCallBlock("call-1", "MotionProjectionTool", Map.of());

        var assistant = ChatMessage.assistant(List.of(toolCall));

        var receipt = new ToolResultBlock("call-1", List.of(new TextBlock("verified")), false);

        var result = ModelRouter.route(true, SUMMARY, Set.of("A"), true, System.nanoTime() + 5_000_000_000L,

                (name, messages, deadline, allowTools) -> {

                    assertTrue(allowTools);

                    attempts.add(name);

                    if (attempts.size() == 1) {

                        assertEquals(2, messages.size());

                        return assistant;

                    }

                    assertEquals(assistant, messages.get(2));

                    assertEquals(ChatMessage.tool(receipt), messages.get(3));

                    if (attempts.size() == 2) throw new HttpTimeoutException("fixture");

                    return ChatMessage.assistant("```json\n" + RELINK + "\n```");

                }, call -> { assertEquals(toolCall, call); return receipt; });

        assertEquals(List.of("reviewChatModel14b", "reviewChatModel14b", "reviewChatModel7b"), attempts);

        assertEquals(List.of(ModelRouter.FOURTEEN, ModelRouter.FOURTEEN, ModelRouter.SEVEN),

                result.calls().stream().map(ModelRouter.Call::model).toList());

        assertEquals("HttpTimeoutException", result.calls().get(1).error());

        assertEquals("A", result.advice().candidate());

    }



    @Test public void roundsAreBoundedAndLastTurnCannotStartMoreTools() {

        var executed = new ArrayList<String>();

        var result = ModelRouter.route(true, SUMMARY, Set.of(), false, System.nanoTime() + 5_000_000_000L,

                (name, messages, deadline, allowTools) -> ChatMessage.assistant(List.of(new ToolCallBlock("call", "tool", Map.of()))),

                call -> { executed.add(call.getName()); return new ToolResultBlock(call.getCallId(), List.of(), false); });

        assertEquals(4, result.calls().size());

        assertEquals(3, executed.size());

        assertEquals("tool_round_limit", result.error());

        assertNull(result.advice());

    }



    @Test public void thirdPrimaryTimeoutLeavesFourthRequestForSevenBFinalWithoutTools() {

        var models = new ArrayList<String>();

        var tool = new ToolCallBlock("call", "tool", Map.of());

        long overallDeadline = System.nanoTime() + 25_000_000_000L;

        var result = ModelRouter.route(true, SUMMARY, Set.of(), false, overallDeadline,

                (name, messages, requestDeadline, allowTools) -> {

                    models.add(name);

                    if (models.size() <= 3) {

                        assertTrue(allowTools);

                        assertTrue(overallDeadline - requestDeadline > 7_000_000_000L);

                        if (models.size() == 3) throw new HttpTimeoutException("fixture");

                        return ChatMessage.assistant(List.of(tool));

                    }

                    assertFalse(allowTools);

                    assertEquals(overallDeadline, requestDeadline);

                    assertEquals(7, messages.size());

                    for (int i : List.of(2, 4)) {

                        assertEquals(ChatMessage.assistant(List.of(tool)), messages.get(i));

                        assertEquals(ChatMessage.tool(new ToolResultBlock(tool.getCallId(),

                                List.of(new TextBlock("verified")), false)), messages.get(i + 1));

                    }

                    assertTrue(messages.get(6).getText().contains("strict JSON"));

                    return ChatMessage.assistant("My conclusion:\n```JSON\n" + NOTE + "\n```\nDone.");

                }, call -> new ToolResultBlock(call.getCallId(), List.of(new TextBlock("verified")), false));

        assertEquals(List.of("reviewChatModel14b", "reviewChatModel14b", "reviewChatModel14b", "reviewChatModel7b"), models);

        assertEquals("HttpTimeoutException", result.calls().get(2).error());

        assertNull(result.error());

        assertEquals("NOTE", result.advice().decision());

    }



    @Test public void earlyPrimaryTimeoutLeavesToolAndFinalBudgetForSevenB() {

        var tool = new ToolCallBlock("call", "tool", Map.of());

        var allowed = new ArrayList<Boolean>();

        long overallDeadline = System.nanoTime() + 25_000_000_000L;

        var result = ModelRouter.route(true, SUMMARY, Set.of(), false, overallDeadline,

                (name, messages, requestDeadline, allowTools) -> {

                    allowed.add(allowTools);

                    if (name.equals("reviewChatModel14b") || allowed.size() == 3) {

                        assertTrue(requestDeadline < overallDeadline);

                        throw new HttpTimeoutException("fixture");

                    }

                    if (allowed.size() == 2) return ChatMessage.assistant(List.of(tool));

                    assertEquals(overallDeadline, requestDeadline);

                    assertTrue(messages.get(4).getText().contains("strict JSON"));

                    return ChatMessage.assistant(NOTE);

                }, call -> new ToolResultBlock(call.getCallId(), List.of(new TextBlock("verified")), false));

        assertEquals(List.of(true, true, true, false), allowed);

        assertNull(result.error());

        assertEquals("NOTE", result.advice().decision());

    }



    @Test public void strictJsonAllowsNoteOnlyForNonRelink() throws Exception {

        assertEquals("NOTE", ModelRouter.parse(NOTE, Set.of(), false).decision());

        assertEquals("NOTE", ModelRouter.parse("Conclusion: " + NOTE + " done.", Set.of(), false).decision());

        assertThrows(IllegalArgumentException.class, () -> ModelRouter.parse("[" + NOTE + "]", Set.of(), false));

        assertThrows(IllegalArgumentException.class, () -> ModelRouter.parse(" ", Set.of(), false));

        assertThrows(IllegalArgumentException.class, () -> ModelRouter.parse(NOTE, Set.of(), true));

        assertThrows(IllegalArgumentException.class, () -> ModelRouter.parse(RELINK, Set.of("B"), true));

        assertThrows(Exception.class, () -> ModelRouter.parse(NOTE + NOTE, Set.of(), false));

        assertThrows(Exception.class, () -> ModelRouter.parse(NOTE.replace("\"decision\"", "\"decision\":\"NOTE\",\"decision\""), Set.of(), false));

    }



    @Test public void expiredOrDisabledModelMakesNoCall() {

        for (boolean configured : List.of(true, false)) {

            var result = ModelRouter.route(configured, SUMMARY, Set.of(), false, System.nanoTime() - 1,

                    (name, messages, deadline, allowTools) -> { throw new AssertionError("must not call model"); },

                    call -> { throw new AssertionError("must not call tool"); });

            assertTrue(result.calls().isEmpty());

            assertEquals(configured ? "HttpTimeoutException" : "llm_disabled", result.error());

        }

    }


    private static final long WINDOW_END = 2_000_000L;
    private static final FusionConfig WINDOW_CONFIG = new FusionConfig();
    private static final List<String> WINDOW_REFS = List.of("window:w1", "track:T@2000000", "radar:sweep-12");

    @Test public void routesStructuredOperationsAcrossQuadrantsAndLegacyFamilies() {
        assertRoute(BOTH_SUPPORTED, MERGE_ENTITY, "A");
        assertRoute(BOTH_SUPPORTED, SPLIT_ENTITY, "A");
        assertRoute(VISION_ONLY, REJECT_FALSE_TRACK, null);
        assertRoute(VISION_ONLY, SET_MODALITY_TRUST, null);
        assertRoute(RADAR_ONLY, SET_MODALITY_TRUST, null);
        assertRoute(NEITHER_SUPPORTED, BLIND_ZONE_ASSESS, null);
        assertRoute(OCCLUSION_RELINK, "RELINK", "A");
        assertRoute(MISSING_EVIDENCE, "NOTE", null);
        assertRoute(LATE_RADAR, "NOTE", null);
        assertRoute(LEGACY, "NOTE", null);
        for (var kind : AnomalyEvent.Type.values()) {
            var request = request(kind, null, null, WINDOW_REFS, motion(100, 1, false));
            assertPending(call(request, SET_MODALITY_TRUST, null, .96, WINDOW_REFS), "unsupported_action");
        }
        var blind = request(NEITHER_SUPPORTED, SET_MODALITY_TRUST, null, WINDOW_REFS, motion(100, 1, false));
        assertPending(call(blind, SET_MODALITY_TRUST, null, .96, WINDOW_REFS), "unsupported_action");
    }

    @Test public void calibratedMotionHardGatesSurviveHighVisualSimilarity() {
        assertMotionVeto(motion(100, 80, false), "velocity_counter_evidence");
        assertMotionVeto(motion(100_000, 1, false), "unreachable_envelope");
    }

    @Test public void ambiguousOrWeakStructuredAnswersDoNotGuess() {
        var clear = request(BOTH_SUPPORTED, MERGE_ENTITY, "A", WINDOW_REFS, motion(100, 1, false));
        assertPending(call(clear, MERGE_ENTITY, "A", .40, WINDOW_REFS), "low_confidence");
        assertPending(call(clear, MERGE_ENTITY, "A", .96, List.of(WINDOW_REFS.get(0))), "insufficient_cited_evidence");
        assertPending(call(clear, MERGE_ENTITY, "A", .96, List.of("fabricated", WINDOW_REFS.get(1), WINDOW_REFS.get(2))),
                "insufficient_cited_evidence");
        assertPending(call(clear, MERGE_ENTITY, "B", .96, WINDOW_REFS), "unsupported_action");
        var tied = motion(100, 1, true);
        assertNotNull(tied.first());
        assertNotNull(tied.second());
        assertEquals(0, tied.topMargin(), 0);
        assertTrue(tied.topMargin() < WINDOW_CONFIG.relinkMinVisualMargin);
        assertPending(call(request(BOTH_SUPPORTED, MERGE_ENTITY, tied.first().candidateId(), WINDOW_REFS, tied),
                MERGE_ENTITY, tied.first().candidateId(), .99, WINDOW_REFS), "identity_evidence_blocked");
        var abstained = call(clear, "ABSTAIN", null, .20, List.of());
        assertEquals("ABSTAIN", abstained.decision());
        assertNull(abstained.candidate());
    }

    @Test public void agentPublishesCanonicalEntityAndRevisionScopeFromWindowEvidence() throws Exception {
        String run = UUID.randomUUID().toString();
        var target = observation(run, "T", "E-T", WINDOW_END, 100, 1);
        var anomaly = new AnomalyEvent("scenario", run, "T", WINDOW_END, NEITHER_SUPPORTED, "blind window",
                "clip", null, null, 3L, null, null, "w1", 1_000_000L, WINDOW_END,
                new AnomalyEvent.EvidenceWindowSummary(1_000_000L, WINDOW_END, 0, 0, "MISSING", "NO_RETURN"),
                null, "E-T", "policy-2");
        var input = new ReviewInput("review", "attempt", anomaly, WINDOW_END + 3_000_000L, Map.of(), List.of(target));
        var harness = new NavigationActionStateSerdeTest.ActionHarness();
        harness.config.setBool(NavigationReviewAgent.HISTORICAL_REPLAY, true);
        harness.config.setBool(NavigationReviewAgent.DISTRIBUTED_LLM_CONFIGURED, false);
        harness.config.setBool(NavigationReviewAgent.DISTRIBUTED_VLM_CONFIGURED, false);
        var envelope = JSON.createObjectNode().put("kind", "REVIEW").put("body", JSON.writeValueAsString(input));
        NavigationReviewAgent.review(new InputEvent(Tuple3.of("scenario", run, envelope.toString())), harness.context());
        assertEquals(1, harness.output.size());
        var answer = JSON.readValue((String) harness.output.get(0).getOutput(), NavigationReviewAgent.Answer.class);
        assertEquals(BLIND_ZONE_ASSESS, answer.review().path("decision").asText());
        assertEquals("E-T", answer.review().path("canonical_entity_id").asText());
        assertEquals("w1", answer.review().path("window_id").asText());
        var command = answer.command();
        assertNotNull(command);
        assertEquals(BLIND_ZONE_ASSESS, command.operation());
        assertEquals("E-T", command.sourceAnomaly().canonicalEntityId());
        assertEquals("policy-2", command.policyVersion());
        assertEquals(Map.of("E-T", 7L), command.expectedEntityVersions());
        assertEquals(input.expiresAtUs(), command.expiresAtUs().longValue());
        assertEquals(new RevisionScope("TRACKLET", List.of("E-T"), List.of("T"), 1_000_000L,
                command.payload().path("endUs").asLong()), command.scope());
        assertTrue(command.scope().endUs() > WINDOW_END);
        assertTrue(command.evidenceRefs().stream().anyMatch(ref -> ref.startsWith("radar:")));
    }

    private static void assertRoute(AnomalyEvent.Type kind, String op, String candidate) {
        var request = request(kind, op, candidate, WINDOW_REFS, motion(100, 1, false));
        var answer = call(request, op, candidate, .96, WINDOW_REFS);
        assertEquals(kind.name(), op, answer.decision());
        assertEquals(candidate, answer.candidate());
        assertEquals(.96, answer.confidence(), 0);
        assertEquals(WINDOW_REFS, answer.evidenceRefs());
    }

    @Test
    public void clippedAxisUsesFilteredExtentWhileCompleteBoxesRetainScaleVeto() {
        long t = WINDOW_END - 500_000;
        double edge = WINDOW_CONFIG.frameWidthPx;
        var state = new TrackState("scenario", "run", "A", t, edge - 5, 100, 250, 20, 0, 0,
                null, null, 10, 0, "clip", "A", 9, null);
        var query = new Evidence(observation("run", "T", "E-T", WINDOW_END, edge - 150, 0).track(),
                null, "query", 20, new DetectionBox(edge - 280, 90, edge - 20, 110, .95, 0, "boat"));
        var clipped = new Evidence(state, null, "clipped", 8, new DetectionBox(edge - 8, 90, edge, 110, .95, 0, "boat"));
        var measured = new Evidence(state, null, "measured", 8,
                new DetectionBox(edge - 13, 90, edge - 5, 110, .95, 0, "boat"));
        var motion = new MotionProjectionTool();
        assertTrue(motion.check(query, clipped, WINDOW_CONFIG).feasible());
        assertEquals("box_scale", motion.check(query, measured, WINDOW_CONFIG).reason());
    }

    private static void assertMotionVeto(MotionProjectionTool.Ranking ranking, String reason) {
        var rejected = ranking.results().get(0);
        assertEquals("A", rejected.candidateId());
        assertEquals(reason, rejected.hardGateReason());
        assertFalse(rejected.check().feasible());
        assertNull(ranking.first());
        var request = request(BOTH_SUPPORTED, MERGE_ENTITY, "A", WINDOW_REFS, ranking);
        assertEquals(.999, request.toolEvidence().at("/gallery/scores/E-A").asDouble(), 0);
        assertPending(call(request, MERGE_ENTITY, "A", .999, WINDOW_REFS), "identity_evidence_blocked");
        var relink = request(OCCLUSION_RELINK, "RELINK", "A", WINDOW_REFS, ranking);
        assertPending(call(relink, "RELINK", "A", .999, WINDOW_REFS), "identity_evidence_blocked");
    }

    private static MotionProjectionTool.Ranking motion(double center, double velocity, boolean tie) {
        var query = observation("run", "T", "E-T", WINDOW_END, center, velocity);
        var a = observation("run", "A", "E-A", WINDOW_END - 500_000, 100, 1);
        var b = observation("run", "B", "E-B", WINDOW_END - 500_000, 100, 1);
        return new MotionProjectionTool().rank("w1", 0, query, tie ? List.of(a, b) : List.of(a), WINDOW_CONFIG);
    }

    private static Evidence observation(String run, String track, String entity, long time, double center, double speed) {
        var state = new TrackState("scenario", run, track, time, center, 100, 20, 20, 0, 0,
                100.0, speed, 4, 0, "clip", track, 3, time, entity, 7, EntityIdentity.TrackPhase.CONFIRMED,
                ModalityState.UNKNOWN, null, time, time);
        var cluster = new Cluster(time, 100, 1, 1, speed, speed, center, 100.0, 0.0, null, List.of(4));
        var box = new DetectionBox(center - 10, 90, center + 10, 110, .95, 0, "boat");
        return new Evidence(state, cluster, "frame:" + track + "@" + time, 1, box, "valid", true);
    }

    private static StructuredReviewModelClient.Request request(AnomalyEvent.Type kind, String op, String candidate,
                                                                 List<String> refs, MotionProjectionTool.Ranking ranking) {
        var tools = JSON.createObjectNode().put("candidate_entity_id", "E-A")
                .put("minimum_visual_score", WINDOW_CONFIG.relinkMinVisualSim)
                .put("minimum_motion_margin", WINDOW_CONFIG.relinkMinVisualMargin);
        tools.set("motion_ranking", JSON.valueToTree(ranking));
        tools.putObject("gallery").put("hasUsableVisualEvidence", true).putObject("scores").put("E-A", .999);
        var proposal = op == null ? null : new StructuredReviewModelClient.Proposal(op, candidate, .80, refs);
        return new StructuredReviewModelClient.Request(kind, "w1", Map.of("E-T", 7L, "E-A", 5L), tools, proposal);
    }

    private static ModelRouter.Advice call(StructuredReviewModelClient.Request request, String decision,
                                           String candidate, double confidence, List<String> refs) {
        var response = JSON.createObjectNode().put("decision", decision).put("candidate_track_id", candidate)
                .put("confidence", confidence).put("reason", "fixture conclusion");
        response.set("cited_evidence", JSON.valueToTree(refs));
        var result = ModelRouter.route(true, request, System.nanoTime() + 5_000_000_000L,
                (model, messages, deadline, allowTools) -> {
                    assertEquals("reviewChatModel14b", model);
                    assertFalse(allowTools);
                    assertEquals(2, messages.size());
                    assertTrue(messages.get(0).getText().contains("four-quadrant"));
                    var sent = JSON.readTree(messages.get(1).getText());
                    assertEquals(request.type().name(), sent.path("type").asText());
                    assertEquals(request.windowId(), sent.path("windowId").asText());
                    assertEquals(7L, sent.at("/snapshotVersions/E-T").asLong());
                    assertEquals(JSON.readTree(JSON.writeValueAsString(request)), sent);
                    return ChatMessage.assistant(response.toString());
                });
        assertNull(result.error());
        assertEquals(List.of(ModelRouter.FOURTEEN), result.calls().stream().map(ModelRouter.Call::model).toList());
        assertNotNull(result.advice());
        return result.advice();
    }

    private static void assertPending(ModelRouter.Advice advice, String reason) {
        assertEquals("PENDING", advice.decision());
        assertEquals(reason, advice.reason());
        assertNull(advice.candidate());
        assertTrue(advice.evidenceRefs().isEmpty());
    }
}

