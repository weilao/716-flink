package cn.ship716.nav.agent;

import cn.ship716.nav.contract.AnomalyEvent;
import cn.ship716.nav.contract.RadarPoint;
import cn.ship716.nav.contract.RadarSweepEvent;
import cn.ship716.nav.contract.RevisionCommand;
import cn.ship716.nav.contract.RevisionReceipt;
import cn.ship716.nav.contract.FusionConfig;
import cn.ship716.nav.fusion.ReviewInput;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.agents.api.InputEvent;
import org.apache.flink.agents.api.OutputEvent;
import org.apache.flink.agents.api.context.MemoryObject;
import org.apache.flink.agents.api.context.RunnerContext;
import org.apache.flink.agents.plan.AgentConfiguration;
import org.apache.flink.api.java.tuple.Tuple3;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static cn.ship716.nav.agent.NavigationReviewAgent.JSON;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import org.apache.flink.agents.api.Event;
import org.apache.flink.agents.runtime.actionstate.ActionState;
import org.apache.flink.agents.runtime.actionstate.ActionStateSerde;
import org.junit.Test;

import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class NavigationActionStateSerdeTest {
    @Test
    public void restoresNavigationEventSubtypesFromActionState() {
        List<Event> events = List.of(
                new OcclusionRelinkEvent("relink"),
                new MissingEvidenceEvent("missing"),
                new LateRadarEvent("radar"),
                new ReviewFeedbackEvent("feedback"));
        for (Event event : events) {
            event.setAttr("sequence", 17);
            event.setAttachment("context", Map.of("frame", 42));
            ActionState original = new ActionState(event);
            original.addEvent(event);
            original.markCompleted();

            ActionState restored = ActionStateSerde.deserialize(ActionStateSerde.serialize(original));

            assertTrue(restored.isCompleted());
            assertEquals(1, restored.getOutputEvents().size());
            assertEventEquals(event, restored.getTaskEvent());
            assertEventEquals(event, restored.getOutputEvents().get(0));
        }
    }

    @Test
    public void roundTripsMixedLegacyAndVersionedIdentityEventsAcrossCheckpoint() throws Exception {
        var legacy = new LateRadarEvent("{\"targetId\":\"track-a\",\"schemaVersion\":1}");
        var modern = new ReviewFeedbackEvent("{\"schemaVersion\":2,\"eventId\":\"event-a\",\"canonicalEntityId\":\"entity-a\",\"entityVersion\":7,\"status\":\"PENDING\"}");
        var state = new ActionState(legacy);
        state.addEvent(modern);
        state.markCompleted();
        var restored = ActionStateSerde.deserialize(ActionStateSerde.serialize(state));
        assertTrue(restored.isCompleted());
        assertEventEquals(legacy, restored.getTaskEvent());
        assertEquals(1, restored.getOutputEvents().size());
        assertEventEquals(modern, restored.getOutputEvents().get(0));
        var payload = JSON.readTree((String) restored.getOutputEvents().get(0).getAttr("body"));
        assertEquals(2, payload.path("schemaVersion").asInt());
        assertEquals("PENDING", payload.path("status").asText());
    }
    private static void assertEventEquals(Event expected, Event actual) {
        assertEquals(expected.getClass(), actual.getClass());
        assertEquals(expected.getId(), actual.getId());
        assertEquals(expected.getType(), actual.getType());
        assertEquals(expected.getAttributes(), actual.getAttributes());
        assertEquals(expected.getAttachments(), actual.getAttachments());
    }

    private static final long END = 2_000_000L;
    private static final long EXPIRY = 5_000_000L;

    @Test
    public void restoresMixedLegacyAndWindowedContractsInOneActionState() throws Exception {
        String run = UUID.randomUUID().toString();
        var modern = windowInput(run, "modern", "attempt", EXPIRY);
        var old = JSON.readTree("""
                {"reviewId":"legacy","attemptId":"old-attempt","expiresAtUs":5000000,
                 "candidateVersions":{},"history":[],"anomaly":{"scenarioId":"scenario","runId":"old-run",
                 "targetId":"track","eventTimeUs":2000000,"type":"MISSING_EVIDENCE","detail":"legacy"}}
                """);
        var oldCommand = JSON.readTree("""
                {"scenarioId":"scenario","runId":"old-run","targetId":"track","expectedVersion":4,
                 "eventTimeUs":2000000,"operation":"NOTE","commandId":"old-command"}
                """);
        var oldReceipt = JSON.readTree("""
                {"scenarioId":"scenario","runId":"old-run","targetId":"track","commandId":"old-command",
                 "eventTimeUs":2000000,"emittedAtUs":2000001,"status":"applied","version":5}
                """);
        var command = command(modern);
        var audit = new ReviewRecord("onModalityWindow");
        audit.windowId = modern.anomaly().windowId();
        audit.windowStartUs = modern.anomaly().windowStartUs();
        audit.windowEndUs = modern.anomaly().windowEndUs();
        audit.canonicalEntityId = modern.anomaly().canonicalEntityId();
        audit.quadrant = modern.anomaly().type().name();
        audit.expectedEntityVersions.putAll(modern.expectedEntityVersions());
        audit.expiresAtUs = modern.expiresAtUs();
        audit.revisionId = command.revisionId();
        ObjectNode auditRow = JSON.createObjectNode().put("review_id", modern.reviewId());
        audit.writeTo(auditRow);
        var answer = new NavigationReviewAgent.Answer(modern.attemptId(), "scenario", run, command, auditRow);

        var state = new ActionState(new MissingEvidenceEvent(old.toString()));
        state.addEvent(new LateRadarEvent(JSON.writeValueAsString(modern)));
        state.addEvent(feedback("RESULT", answer));
        state.addEvent(feedback("RESULT", JSON.createObjectNode().put("attemptId", "old-attempt")
                .put("scenarioId", "scenario").put("runId", "old-run")
                .set("command", oldCommand)));
        state.addEvent(feedback("RECEIPT", Map.of("reviewId", "legacy", "receipt", oldReceipt)));
        var statuses = List.of(RevisionReceipt.WAITING, RevisionReceipt.APPLIED,
                RevisionReceipt.EXPIRED, RevisionReceipt.ROLLED_BACK);
        for (String status : statuses) state.addEvent(feedback("RECEIPT", Map.of(
                "reviewId", modern.reviewId(), "receipt", receipt(command, status))));
        state.markCompleted();

        var restored = restore(state);
        assertTrue(restored.isCompleted());
        assertEquals(8, restored.getOutputEvents().size());
        var legacy = JSON.readValue((String) restored.getTaskEvent().getAttr("body"), ReviewInput.class);
        assertEquals(AnomalyEvent.Type.MISSING_EVIDENCE, legacy.anomaly().type());
        assertNull(legacy.anomaly().windowId());
        assertNull(legacy.anomaly().canonicalEntityId());
        assertNull(legacy.anomaly().policyVersion());
        assertTrue(legacy.rawRadar().isEmpty());
        assertTrue(legacy.expectedEntityVersions().isEmpty());
        assertEquals(modern, JSON.readValue((String) restored.getOutputEvents().get(0).getAttr("body"), ReviewInput.class));
        var restoredAnswer = JSON.treeToValue(body(restored.getOutputEvents().get(1)), NavigationReviewAgent.Answer.class);
        assertEquals(answer.command(), restoredAnswer.command());
        assertEquals(JSON.readTree(JSON.writeValueAsString(auditRow)), restoredAnswer.review());
        assertEquals(EXPIRY, restoredAnswer.review().path("expires_at_us").asLong());
        assertEquals(7, restoredAnswer.review().path("expected_entity_versions").path("entity").asLong());
        var legacyCommand = JSON.treeToValue(body(restored.getOutputEvents().get(2)).path("command"), RevisionCommand.class);
        assertEquals("old-command", legacyCommand.commandId());
        assertNull(legacyCommand.scope());
        assertNull(legacyCommand.revisionId());
        assertNull(legacyCommand.expiresAtUs());
        var legacyReceipt = JSON.treeToValue(body(restored.getOutputEvents().get(3)).path("receipt"), RevisionReceipt.class);
        assertEquals(RevisionReceipt.APPLIED, legacyReceipt.status());
        assertTrue(legacyReceipt.afterVersions().isEmpty());
        assertFalse(legacyReceipt.finalized());
        for (int i = 0; i < statuses.size(); i++) {
            assertEquals(receipt(command, statuses.get(i)), JSON.treeToValue(
                    body(restored.getOutputEvents().get(4 + i)).path("receipt"), RevisionReceipt.class));
        }
    }

    @Test
    public void recoveredFeedbackDoesNotReopenSettledReviewsOrDoubleCountReceipts() throws Exception {
        var harness = new ActionHarness();
        for (String terminal : List.of(RevisionReceipt.APPLIED, RevisionReceipt.EXPIRED, RevisionReceipt.ROLLED_BACK)) {
            var input = windowInput(UUID.randomUUID().toString(), terminal, "attempt-" + terminal, EXPIRY);
            var command = command(input);
            var result = new NavigationReviewAgent.Answer(input.attemptId(), "scenario", input.anomaly().runId(),
                    command, JSON.createObjectNode().put("review_id", input.reviewId()).put("expires_at_us", EXPIRY));
            var settled = receipt(command, terminal);
            long before = NavigationReviewAgent.metricsSnapshot().terminalReceiptsByStatus().getOrDefault(terminal, 0L);
            harness.deliver("RESULT", result);
            var extended = new NavigationReviewAgent.Answer(result.attemptId(), result.scenarioId(), result.runId(),
                    command.withExpiresAtUs(EXPIRY + END),
                    JSON.createObjectNode().put("review_id", input.reviewId()).put("expires_at_us", EXPIRY + END));
            harness.deliver("RESULT", extended);
            var retried = JSON.readValue((String) harness.output.get(harness.output.size() - 1).getOutput(),
                    NavigationReviewAgent.Answer.class);
            assertEquals(EXPIRY, retried.command().expiresAtUs().longValue());
            assertEquals(EXPIRY, retried.review().path("expires_at_us").asLong());
            harness.deliver("RECEIPT", Map.of("reviewId", input.reviewId(), "receipt", receipt(command, RevisionReceipt.WAITING)));
            assertEquals(RevisionReceipt.WAITING, harness.status(input.reviewId()));
            harness.deliver("RECEIPT", Map.of("reviewId", input.reviewId(), "receipt", settled));
            var recovered = new ActionHarness();
            recovered.shortTerm.putAll(harness.shortTerm);
            recovered.sensory.putAll(harness.sensory);
            recovered.deliver("RECEIPT", Map.of("reviewId", input.reviewId(), "receipt", settled));
            recovered.deliver("RECEIPT", Map.of("reviewId", input.reviewId(), "receipt", receipt(command, RevisionReceipt.WAITING)));
            var conflicting = terminal.equals(RevisionReceipt.EXPIRED) ? RevisionReceipt.APPLIED : RevisionReceipt.EXPIRED;
            recovered.deliver("RECEIPT", Map.of("reviewId", input.reviewId(), "receipt", receipt(command, conflicting)));
            recovered.deliver("RESULT", extended);
            assertEquals(terminal, recovered.status(input.reviewId()));
            assertEquals(settled, JSON.readValue((String) recovered.sensory.get("receipt"), RevisionReceipt.class));
            assertEquals(before + 1, NavigationReviewAgent.metricsSnapshot().terminalReceiptsByStatus().get(terminal).longValue());
            assertEquals(1, recovered.output.size());
            var replay = JSON.readValue((String) recovered.output.get(0).getOutput(), NavigationReviewAgent.Answer.class);
            assertNull(replay.command());
            assertEquals("review_expired_or_applied", replay.review().path("reason").asText());
            assertEquals(EXPIRY, replay.review().path("expires_at_us").asLong());
        }
    }

    @Test
    public void timeoutReplayKeepsInitialExpiryAndHonorsRetryBudget() throws Exception {
        var cfg = new FusionConfig();
        cfg.slowTimeoutMs = 40;
        cfg.slowRetryBudget = 1;
        String run = UUID.randomUUID().toString();
        try (var session = new NavigationPipelineJob.Session(cfg, null, null)) {
            for (int attempt = 1; attempt <= 2; attempt++) {
                var input = windowInput(run, "retry", "attempt-" + attempt, EXPIRY + (attempt - 1) * END);
                var saved = restore(new ActionState(new LateRadarEvent(JSON.writeValueAsString(input))));
                var replayed = JSON.readValue((String) saved.getTaskEvent().getAttr("body"), ReviewInput.class);
                assertTrue(session.admit(replayed));
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                String output;
                while ((output = session.results.poll()) == null && System.nanoTime() < deadline) Thread.sleep(2);
                assertNotNull(output);
                var result = JSON.readValue(output, NavigationReviewAgent.Answer.class);
                assertEquals("PENDING", result.review().path("decision").asText());
                assertEquals("slow_timeout", result.review().path("reason").asText());
                assertEquals(EXPIRY, result.review().path("expires_at_us").asLong());
                assertNull(result.command());
                session.complete("scenario", run, replayed.attemptId());
            }
            assertFalse(session.admit(windowInput(run, "retry", "attempt-3", EXPIRY + END)));
            session.observeTime("scenario", run, EXPIRY);
            assertFalse(session.admit(windowInput(run, "retry", "attempt-4", EXPIRY + END)));
            assertEquals(2, session.metricsSnapshot().timeoutCount());
            assertEquals(2, session.metricsSnapshot().pendingFallbackCount());
            assertEquals(1, session.metricsSnapshot().expiredCount());
        }
    }

    @Test
    public void eventTimeProgressDoesNotRejectAnAdmittedRevisionBeforeItsDeadline() {
        var cfg = new FusionConfig();
        String run = UUID.randomUUID().toString();
        var input = windowInput(run, "late-merge", "late-merge-attempt", EXPIRY);
        try (var session = new NavigationPipelineJob.Session(cfg, null, null)) {
            assertTrue(session.admit(input));
            session.observeTime("scenario", run, END + 1_000_000);

            var command = command(input);
            assertNull(session.offerRevision(new cn.ship716.nav.fusion.RevisionTransport.Submission(
                    input.attemptId(), command, "{}")));

            var submitted = session.transport.pollRevision("scenario", run);
            assertNotNull(submitted);
            assertEquals(command.revisionId(), submitted.command().revisionId());
            assertEquals(1L, session.metricsSnapshot().commandsIssuedByOp().get(command.operation()).longValue());
        }
    }

    @Test
    public void localReplayOnlyMarksAnExplicitLlmEndpointConfigured() {
        assertFalse(NavigationPipelineJob.llmConfigured(Map.of()));
        assertFalse(NavigationPipelineJob.llmConfigured(Map.of("llm-url", " ")));
        assertTrue(NavigationPipelineJob.llmConfigured(Map.of("llm-url", "http://127.0.0.1:18190/v1")));
    }

    private static ReviewInput windowInput(String run, String id, String attempt, long expiry) {
        var sweep = new RadarSweepEvent("scenario", run, "clip", END, END + 1, List.of(
                new RadarPoint(END, 100, 1, 1, 2, 0, -5, 100, 3, 0, 4, 5, true)));
        var anomaly = new AnomalyEvent("scenario", run, "track", END, AnomalyEvent.Type.NEITHER_SUPPORTED,
                "window", "clip", END, null, 4L, null, null, "window-1", END - 100, END,
                new AnomalyEvent.EvidenceWindowSummary(END - 100, END, 0, 1, "MISSING", "NO_RETURN"),
                new AnomalyEvent.UnassociatedRadarSummary(END, END - 100, END, 1., 3., 90., 110., 0., 2.,
                        0.8, List.of(0), List.of("radar:0"), false, true), "entity", "policy-2");
        return new ReviewInput(id, attempt, anomaly, expiry, Map.of(), List.of(),
                List.of(new ReviewInput.RawRadarSample(sweep, Set.of(0), false, true)), Map.of("entity", 7L));
    }

    private static RevisionCommand command(ReviewInput input) {
        var anomaly = input.anomaly();
        return new RevisionCommand("scenario", anomaly.runId(), "track", 4, END, RevisionCommand.BLIND_ZONE_ASSESS,
                "radar:0", "clip", "cmd-" + input.reviewId(), null, null, null, anomaly,
                "rev-" + input.reviewId(), new RevisionCommand.RevisionScope("TRACKLET", List.of("entity"),
                List.of("track"), END - 100, END), END, input.expiresAtUs(), 0.9, input.expectedEntityVersions(),
                JSON.createObjectNode().put("endUs", Math.toIntExact(END)), List.of("radar:0"), anomaly.policyVersion(), null);
    }

    private static RevisionReceipt receipt(RevisionCommand command, String status) {
        return new RevisionReceipt("scenario", command.runId(), "clip", command.commandId(), "track", END, END + 1,
                status, status + " evidence", 5L, command.revisionId(), command.scope(), List.of("entity"),
                Map.of("entity", 7L), Map.of("entity", 8L), "decision:1",
                RevisionReceipt.ROLLED_BACK.equals(status) ? "rev-prior" : null, !RevisionReceipt.WAITING.equals(status));
    }

    private static ActionState restore(ActionState state) {
        return ActionStateSerde.deserialize(ActionStateSerde.serialize(state));
    }

    private static ObjectNode envelope(String kind, Object value) throws Exception {
        return JSON.createObjectNode().put("kind", kind).put("body", JSON.writeValueAsString(value));
    }

    private static ReviewFeedbackEvent feedback(String kind, Object value) throws Exception {
        return new ReviewFeedbackEvent(envelope(kind, value).toString());
    }

    private static JsonNode body(Event event) throws Exception {
        return JSON.readTree(JSON.readTree((String) event.getAttr("body")).path("body").asText());
    }

    static final class ActionHarness {
        final AgentConfiguration config = new AgentConfiguration();
        final List<OutputEvent> output = new ArrayList<>();
        final Map<String, Object> shortTerm = new HashMap<>(), sensory = new HashMap<>();
        private final List<Event> routed = new ArrayList<>();

        RunnerContext context() {
            return (RunnerContext) Proxy.newProxyInstance(RunnerContext.class.getClassLoader(),
                    new Class<?>[]{RunnerContext.class}, (proxy, method, args) -> switch (method.getName()) {
                        case "getConfig" -> config;
                        case "getSensoryMemory" -> memory(sensory);
                        case "getShortTermMemory" -> memory(shortTerm);
                        case "sendEvent" -> {
                            if (args[0] instanceof OutputEvent event) output.add(event);
                            else routed.add((Event) args[0]);
                            yield null;
                        }
                        default -> throw new UnsupportedOperationException(method.getName());
                    });
        }

        void deliver(String kind, Object value) throws Exception {
            NavigationReviewAgent.review(new InputEvent(Tuple3.of("scenario", "run", envelope(kind, value).toString())), context());
            assertEquals(1, routed.size());
            var event = restore(new ActionState(routed.remove(0))).getTaskEvent();
            NavigationReviewAgent.onFeedback((ReviewFeedbackEvent) event, context());
        }

        String status(String id) throws Exception {
            return JSON.readTree((String) shortTerm.get("review_states")).path(id).path("status").asText();
        }

        private static MemoryObject memory(Map<String, Object> values) {
            return (MemoryObject) Proxy.newProxyInstance(MemoryObject.class.getClassLoader(), new Class<?>[]{MemoryObject.class},
                    (proxy, method, args) -> switch (method.getName()) {
                        case "set" -> { values.put((String) args[0], args[1]); yield null; }
                        case "isExist" -> values.containsKey(args[0]);
                        case "get" -> Proxy.newProxyInstance(MemoryObject.class.getClassLoader(), new Class<?>[]{MemoryObject.class},
                                (entry, accessor, unused) -> switch (accessor.getName()) {
                                    case "getValue" -> values.get(args[0]);
                                    case "isNestedObject" -> false;
                                    default -> throw new UnsupportedOperationException(accessor.getName());
                                });
                        default -> throw new UnsupportedOperationException(method.getName());
                    });
        }
    }
}
