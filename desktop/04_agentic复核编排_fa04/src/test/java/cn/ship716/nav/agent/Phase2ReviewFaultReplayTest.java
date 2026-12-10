package cn.ship716.nav.agent;

import cn.ship716.nav.contract.AnomalyEvent;
import cn.ship716.nav.contract.DetectionBox;
import cn.ship716.nav.fusion.EvidenceBundle;
import cn.ship716.nav.fusion.ReviewInput;
import com.fasterxml.jackson.databind.JsonNode;
import org.junit.Test;
import java.net.http.HttpTimeoutException;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import static cn.ship716.nav.agent.NavigationReviewAgent.JSON;
import static org.junit.Assert.*;

public class Phase2ReviewFaultReplayTest {
    private static final long TIME = 2_000_000;
    private static final DetectionBox BOX = new DetectionBox(22, 26, 75, 62, .95, 1, "ship");

    private static ReviewInput input(int id, long generation, String attempt, AnomalyEvent.Type kind, boolean physical, boolean conflict) {
        String target = "track/" + id, old = "old/" + id;
        var anomaly = new AnomalyEvent("scenario", "run", target, TIME, kind, "test", "clip", TIME,
                old, 1L, 1L, null);
        var refs = List.of(new EvidenceBundle.CropRef("image/" + id, target, "clip", TIME, "frame.jpg", BOX),
                new EvidenceBundle.CropRef("archive/" + id, old, "clip", TIME - 500_000, "earlier.jpg", BOX));
        var radar = List.of(new EvidenceBundle.RadarBinding(target, "clip/sweep/" + id, TIME,
                "unassociated", 14.0, 0.2, 2, null, null, List.of(1, 2)));
        var h = new EvidenceBundle.Hypothesis(target + "/hypothesis", generation, generation, false, List.of(old), TIME + 5_000_000);
        var bundle = new EvidenceBundle("scenario", "run", "clip", target, "window/" + id, TIME - 200_000,
                TIME, TIME + 5_000_000, kind, generation == 0 ? null : h, "component/" + id, conflict,
                Map.of(old, 1L), Map.of("entity/" + id, 1L),
                List.of(new EvidenceBundle.Physics(old, physical, physical ? null : "radar_counter_evidence", 5.0, .1, .2, 500_000L)), refs, radar, Map.of());
        return new ReviewInput("review/" + id, attempt, anomaly, TIME + 5_000_000, Map.of(), List.of(), List.of(), Map.of(), null, bundle);
    }

    private static class Stub implements Phase2ReviewService.Backend {
        final AtomicInteger visual = new AtomicInteger(), text = new AtomicInteger(), prep = new AtomicInteger();
        final AtomicInteger inFlight = new AtomicInteger(), peak = new AtomicInteger();
        volatile CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(0);
        boolean quality = true, badJson, timeout, disabled, lowConfidence, late;
        final Queue<Integer> textMs = new ConcurrentLinkedQueue<>(), vlmMs = new ConcurrentLinkedQueue<>();
        public String version() { return "stub/v1"; }
        public boolean localEnabled() { return !disabled; }
        public boolean textEnabled() { return !disabled; }
        public KeyframeCropTool.PreparedVisual prepare(EvidenceBundle bundle, long deadline) {
            prep.incrementAndGet();
            if (!quality) return new KeyframeCropTool.PreparedVisual(List.of(), List.of(
                    "{\"query_quality\":{\"border_truncation\":0.25,\"sharpness\":900},\"usable\":false}"), null, "quality_insufficient");
            return new KeyframeCropTool.PreparedVisual(List.of(new KeyframeCropTool.Match(bundle.physics().get(0).candidate(),
                    2, .62, .12, "unresolved")), List.of(),
                    new KeyframeCropTool.Pair("p", bundle.crops().get(0), bundle.crops().get(1)), "local_unresolved");
        }
        public JsonNode compare(KeyframeCropTool.Pair pair, long deadline) throws Exception {
            visual.incrementAndGet();
            peak.accumulateAndGet(inFlight.incrementAndGet(), Math::max);
            try {
                entered.countDown();
                if (!release.await(4, TimeUnit.SECONDS)) throw new HttpTimeoutException("stub timed out");
                if (timeout) throw new HttpTimeoutException("stub timed out");
                if (late) Thread.sleep(3_200);
                Integer delay = vlmMs.poll();
                if (delay != null) Thread.sleep(delay);
                if (badJson) return JSON.readTree("{bad_json");
                var result = JSON.createObjectNode().put("query_frame", pair.query().id())
                        .put("candidate_frame", pair.candidate().id()).put("verdict", lowConfidence ? "uninformative" : "support")
                        .put("reason", lowConfidence ? "fog" : "hull shows the same rail pattern").put("confidence", lowConfidence ? 0 : .91);
                result.putArray("visible_cues").add("hull_shape");
                var flags = result.putArray("quality_flags");
                if (lowConfidence) flags.add("blur");
                return result;
            } finally { inFlight.decrementAndGet(); }
        }
        public JsonNode advise(JsonNode evidence, long deadline) throws Exception {
            text.incrementAndGet();
            peak.accumulateAndGet(inFlight.incrementAndGet(), Math::max);
            try {
                Integer delay = textMs.poll();
                if (delay != null) Thread.sleep(delay);
                var reply = JSON.createObjectNode().put("action", "verify_radar").put("conflict", "Inconsistent sweep and optical range")
                        .put("advice", "复核下一次雷达扫频").put("missing_observation", "Next sweep");
                reply.putArray("support_refs").add(evidence.path("references").get(0).asText());
                return reply;
            } finally { inFlight.decrementAndGet(); }
        }
    }

    @Test public void legacyAdviceAliasKeepsStrictReferencesAndRejectsConflictingFields() throws Exception {
        var refs = JSON.createArrayNode().add("sweep/1");
        var response = JSON.createObjectNode().put("action", "verify_visual").put("conflict", "range conflict")
                .put("missing_observation", "visual evidence").put("concise_advisory_text", "Inspect the next usable frame");
        response.putArray("support_refs").add("sweep/1");
        assertEquals("Inspect the next usable frame", Phase2ReviewService.checkAdvice(response, refs).path("advice").asText());
        assertNull(Phase2ReviewService.checkAdvice(response.deepCopy().put("advice", "Different advice"), refs));
        response.putArray("support_refs").add("unobserved");
        assertNull(Phase2ReviewService.checkAdvice(response, refs));
    }

    @Test public void registeredSixVesselBurstHasCoverageAndOneSharedSlot() throws Exception {
        try (var resource = getClass().getResourceAsStream("/phase2-six-vessel-burst.json")) {
            var script = JSON.readTree(resource);
            var stub = new Stub();
            int accepted = 0, suggestions = 0, degraded = 0, duplicates = 0, routineCalls = 0;
            long vlmMax = 0, textMax = 0;
            try (var service = new Phase2ReviewService(stub)) {
                for (int i = 0; i < script.path("routineEvents").asInt(); i++) {
                    var row = service.submit(input(i, 0, "routine/" + i,
                            i % 2 == 0 ? AnomalyEvent.Type.MISSING_EVIDENCE : AnomalyEvent.Type.BOTH_SUPPORTED, false, false)).get();
                    assertEquals("routine_no_model", row.review().path("reason").asText());
                    assertNull(row.command());
                }
                routineCalls = stub.visual.get() + stub.text.get();
                assertEquals(0, routineCalls);
                for (var round : script.path("rounds")) {
                    stub.entered = new CountDownLatch(1);
                    stub.release = new CountDownLatch(1);
                    round.path("textMilliseconds").forEach(v -> stub.textMs.add(v.asInt()));
                    round.path("visualMilliseconds").forEach(v -> stub.vlmMs.add(v.asInt()));
                    var ids = round.path("priority");
                    var first = input(ids.get(0).asInt(), 1, "first/" + ids.get(0), AnomalyEvent.Type.OCCLUSION_RELINK, true, true);
                    var leading = service.submit(first);
                    assertTrue(stub.entered.await(2, TimeUnit.SECONDS));
                    var repeated = new ArrayList<CompletableFuture<NavigationReviewAgent.Answer>>();
                    for (int i = 0; i < script.path("duplicatesPerRound").asInt(); i++) {
                        repeated.add(service.submit(input(ids.get(0).asInt(), 1, "repeat/" + i + "/" + ids.get(0),
                                AnomalyEvent.Type.OCCLUSION_RELINK, true, true)));
                    }
                    var replaced = service.submit(input(ids.get(1).asInt(), 1, "replaced/" + ids.get(1), AnomalyEvent.Type.OCCLUSION_RELINK, true, true));
                    var next = service.submit(input(ids.get(2).asInt(), 1, "next/" + ids.get(2), AnomalyEvent.Type.OCCLUSION_RELINK, true, true));
                    assertEquals("queue_replaced", replaced.get(1, TimeUnit.SECONDS).review().path("reason").asText());
                    assertNull(replaced.get().command());
                    degraded++;
                    stub.release.countDown();
                    for (var future : List.of(leading, next)) {
                        var answer = future.get(6, TimeUnit.SECONDS);
                        assertNull(answer.command());
                        var audit = answer.review();
                        assertEquals("support", audit.path("vlm").path("verdict").asText());
                        assertEquals("advice_ready", audit.path("reason").asText());
                        assertTrue(audit.hasNonNull("suggestion"));
                        accepted++;
                        suggestions++;
                        var clocks = audit.path("stage_elapsed_us");
                        assertTrue(clocks.path("commit").isNull());
                        assertTrue(clocks.path("vlm_response").asLong() >= clocks.path("vlm_start").asLong());
                        assertTrue(clocks.path("decision").asLong() >= clocks.path("text_response").asLong());
                        vlmMax = Math.max(vlmMax, clocks.path("vlm_response").asLong());
                        textMax = Math.max(textMax, clocks.path("decision").asLong());
                    }
                    for (var duplicate : repeated) {
                        assertTrue(duplicate.get().review().path("single_flight").asBoolean());
                        duplicates++;
                    }
                }
            }
            var pass = script.path("pass");
            int objects = script.path("objects").asInt();
            assertTrue((double) accepted / objects >= pass.path("distinctCoverageMin").asDouble());
            assertTrue((double) suggestions / objects >= pass.path("adviceYieldMin").asDouble());
            assertTrue((double) degraded / objects <= pass.path("degradeMax").asDouble());
            assertTrue(vlmMax <= pass.path("vlmBudgetUs").asLong());
            assertTrue(textMax <= pass.path("textBudgetUs").asLong());
            assertEquals(pass.path("inFlightMax").asInt(), stub.peak.get());
            assertEquals(1, pass.path("waitingMax").asInt());
            assertEquals(4, stub.visual.get());
            assertEquals(4, stub.text.get());
            assertEquals(6, duplicates);
            System.out.println("PHASE2_BURST " + JSON.writeValueAsString(Map.of("ships", objects, "coverage", accepted,
                    "advice", suggestions, "degraded", degraded, "deduplicated", duplicates, "routine_calls", routineCalls,
                    "vlm_calls", stub.visual.get(), "text_calls", stub.text.get(), "vlm_max_us", vlmMax, "text_max_us", textMax)));
        }
    }

    @Test public void simultaneousSixIndependentComponentsNeverAccumulateInvisibleQueue() throws Exception {
        var stub = new Stub();
        stub.release = new CountDownLatch(1);
        try (var service = new Phase2ReviewService(stub)) {
            var burst = new ArrayList<CompletableFuture<NavigationReviewAgent.Answer>>();
            burst.add(service.submit(input(1, 1, "burst/1", AnomalyEvent.Type.OCCLUSION_RELINK, true, true)));
            assertTrue(stub.entered.await(2, TimeUnit.SECONDS));
            for (int i = 2; i <= 6; i++) burst.add(service.submit(input(i, 1, "burst/" + i, AnomalyEvent.Type.OCCLUSION_RELINK, true, true)));
            for (int i = 1; i < 5; i++) {
                assertEquals("queue_replaced", burst.get(i).get(1, TimeUnit.SECONDS).review().path("reason").asText());
                assertNull(burst.get(i).get().command());
            }
            stub.release.countDown();
            assertTrue(burst.get(0).get(3, TimeUnit.SECONDS).review().hasNonNull("suggestion"));
            assertTrue(burst.get(5).get(3, TimeUnit.SECONDS).review().hasNonNull("suggestion"));
            assertEquals(2, stub.text.get());
            assertEquals(2, stub.visual.get());
            assertEquals(1, stub.peak.get());
            System.out.println("PHASE2_SIMULTANEOUS coverage=2/6 advice=2/6 degraded=4/6 peak=1");
        }
    }

    @Test public void competingTracksShareTheSameConflictAdmissionSlot() throws Exception {
        var stub = new Stub();
        stub.release = new CountDownLatch(1);
        var first = input(1, 1, "first", AnomalyEvent.Type.OCCLUSION_RELINK, true, true);
        var peer = input(2, 1, "peer", AnomalyEvent.Type.OCCLUSION_RELINK, true, true);
        var scoped = (com.fasterxml.jackson.databind.node.ObjectNode) JSON.valueToTree(peer.evidenceBundle());
        scoped.put("conflictComponent", first.evidenceBundle().conflictComponent());
        peer = new ReviewInput(peer.reviewId(), peer.attemptId(), peer.anomaly(), peer.expiresAtUs(), peer.candidateVersions(),
                peer.history(), peer.rawRadar(), peer.expectedEntityVersions(), null, JSON.treeToValue(scoped, EvidenceBundle.class));
        try (var service = new Phase2ReviewService(stub)) {
            var leading = service.submit(first);
            assertTrue(stub.entered.await(2, TimeUnit.SECONDS));
            var peerAnswer = service.submit(peer).get(1, TimeUnit.SECONDS);
            assertEquals("component_review_in_flight", peerAnswer.review().path("reason").asText());
            assertNull(peerAnswer.command());
            stub.release.countDown();
            assertTrue(leading.get(6, TimeUnit.SECONDS).review().hasNonNull("suggestion"));
            assertEquals(1, stub.visual.get());
            assertEquals(1, stub.text.get());
        }
    }

    @Test public void aRelinkCanWaitBehindATextOnlyReviewOfTheSameComponent() throws Exception {
        var textStarted = new CountDownLatch(1);
        var releaseText = new CountDownLatch(1);
        var backend = new Stub() {
            @Override public JsonNode advise(JsonNode evidence, long deadline) throws Exception {
                textStarted.countDown();
                if (!releaseText.await(2, TimeUnit.SECONDS)) throw new HttpTimeoutException("text slot timed out");
                return super.advise(evidence, deadline);
            }
        };
        try (var service = new Phase2ReviewService(backend)) {
            var active = service.submit(input(1, 0, "text-first", AnomalyEvent.Type.BOTH_SUPPORTED, false, true));
            assertTrue(textStarted.await(1, TimeUnit.SECONDS));
            var relink = service.submit(input(1, 1, "visual-next", AnomalyEvent.Type.OCCLUSION_RELINK, true, false));
            assertFalse(relink.isDone());
            var laterText = service.submit(input(2, 0, "text-later", AnomalyEvent.Type.BOTH_SUPPORTED, false, true));
            assertEquals("visual_review_waiting", laterText.get(1, TimeUnit.SECONDS).review().path("reason").asText());
            releaseText.countDown();
            assertTrue(active.get(2, TimeUnit.SECONDS).review().hasNonNull("suggestion"));
            var result = relink.get(2, TimeUnit.SECONDS);
            assertEquals("support", result.review().path("vlm").path("verdict").asText());
            assertNull(result.command());
            assertEquals(1, backend.visual.get());
            assertEquals(1, backend.text.get());
            assertEquals(1, backend.peak.get());
        } finally {
            releaseText.countDown();
        }
    }

    @Test public void realHttpAdapterUsesOneToolFreeTextRequestAndOneStructuredVisualRequest() throws Exception {
        var server = com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("127.0.0.1", 0), 0);
        var bodies = new ConcurrentHashMap<String, List<JsonNode>>();
        server.createContext("/", exchange -> {
            String path = exchange.getRequestURI().getPath();
            var data = JSON.readTree(exchange.getRequestBody());
            bodies.computeIfAbsent(path, ignored -> new CopyOnWriteArrayList<>()).add(data);
            var out = JSON.createObjectNode();
            switch (path) {
                case "/evidence/local" -> {
                    out.put("status", "ok");
                    var rows = out.putArray("pairs");
                    for (var pair : data.path("pairs")) {
                        var quality = JSON.createObjectNode().put("usable", true).put("effective_subject_area_px", 800)
                                .put("border_truncation", 0).put("sharpness", 60).put("contrast", .4);
                        quality.putArray("quality_flags");
                        var row = rows.addObject().put("pair_id", pair.path("pair_id").asText()).put("usable", true)
                                .put("local_similarity", .67);
                        row.set("query_quality", quality); row.set("candidate_quality", quality);
                    }
                }
                case "/evidence/vlm" -> {
                    out.put("verdict", "uninformative").putNull("confidence").put("reason", "fog")
                            .put("query_frame", data.path("query").path("track_id").asText())
                            .put("candidate_frame", data.path("candidate").path("track_id").asText());
                    out.putArray("visible_cues"); out.putArray("quality_flags").add("blur");
                    out.put("backend", "vlm_hybrid").put("inference_ms", 8.1).putNull("run_id");
                }
                case "/v1/chat/completions" -> {
                    var request = JSON.readTree(data.path("messages").path(1).path("content").asText());
                    var advice = JSON.createObjectNode().put("action", "verify_visual").put("conflict", "weak visual")
                            .put("missing_observation", "next image").put("advice", "复核下一帧图像");
                    advice.putArray("support_refs").add(request.path("references").get(0).asText());
                    out.putArray("choices").addObject().putObject("message").put("content", advice.toString());
                }
                default -> throw new IllegalStateException(path);
            }
            var response = JSON.writeValueAsBytes(out);
            exchange.sendResponseHeaders(200, response.length);
            try (var stream = exchange.getResponseBody()) { stream.write(response); }
        });
        server.start();
        String base = "http://127.0.0.1:" + server.getAddress().getPort();
        try (var service = new Phase2ReviewService(base, base + "/v1", true, true)) {
            var answer = service.submit(input(1, 1, "http", AnomalyEvent.Type.OCCLUSION_RELINK, true, true)).get(6, TimeUnit.SECONDS);
            assertNull(answer.command());
            assertEquals("fog", answer.review().path("vlm").path("reason").asText());
            assertEquals("blur", answer.review().path("vlm").path("quality_flags").get(0).asText());
            assertTrue(answer.review().hasNonNull("suggestion"));
            assertEquals(Set.of("/evidence/local", "/evidence/vlm", "/v1/chat/completions"), bodies.keySet());
            assertTrue(bodies.values().stream().allMatch(rows -> rows.size() == 1));
            var text = bodies.get("/v1/chat/completions").get(0);
            assertEquals("qwen2.5:14b", text.path("model").asText());
            assertFalse(text.has("tools"));
        } finally { server.stop(0); }
    }

    @Test public void stableLocalMulticueSupportIsStructuredWithoutUnnecessaryVlmCall() throws Exception {
        var stub = new Stub() {
            @Override public boolean textEnabled() { return false; }
            @Override public KeyframeCropTool.PreparedVisual prepare(EvidenceBundle bundle, long deadline) {
                return new KeyframeCropTool.PreparedVisual(List.of(new KeyframeCropTool.Match(
                        bundle.physics().get(0).candidate(), 2, .968, .021, "support")), List.of(), null, "local_informative");
            }
        };
        try (var service = new Phase2ReviewService(stub)) {
            var answer = service.submit(input(1, 1, "local-support", AnomalyEvent.Type.OCCLUSION_RELINK, true, true))
                    .get(3, TimeUnit.SECONDS);
            var verdict = answer.review().path("vlm");
            assertEquals("support", verdict.path("verdict").asText());
            assertEquals("local_multicue", verdict.path("evidence_source").asText());
            assertEquals("old/1", verdict.path("candidate_tracklet_id").asText());
            assertEquals(.968, verdict.path("confidence").asDouble(), .00001);
            assertEquals(0, stub.visual.get());
            assertEquals(0, stub.text.get());
        }
    }

    @Test public void modelDegradationIsMissingEvidenceAndPreservesPhysicalVersions() throws Exception {
        for (String fault : List.of("uninformative", "low_quality", "bad_json", "timeout", "disabled", "physical_gate")) {
            var stub = new Stub();
            stub.lowConfidence = fault.equals("uninformative");
            stub.badJson = fault.equals("bad_json");
            stub.timeout = fault.equals("timeout");
            stub.disabled = fault.equals("disabled");
            stub.quality = !fault.equals("low_quality");
            try (var service = new Phase2ReviewService(stub)) {
                var input = input(1, 1, fault, AnomalyEvent.Type.OCCLUSION_RELINK, !fault.equals("physical_gate"), false);
                var result = service.submit(input).get(4, TimeUnit.SECONDS);
                assertNull(fault, result.command());
                assertEquals(fault, "uninformative", result.review().path("vlm").path("verdict").asText());
                assertTrue(fault, result.review().path("vlm").path("confidence").isNull());
                if (fault.equals("uninformative")) assertEquals("blur", result.review().path("vlm").path("quality_flags").get(0).asText());
                assertEquals(input.evidenceBundle().digest(), result.review().path("evidence_digest").asText());
                assertEquals(input.evidenceBundle().entityVersions(), JSON.convertValue(result.review().path("expected_entity_versions"),
                        new com.fasterxml.jackson.core.type.TypeReference<Map<String, Long>>() {}));
                assertEquals(fault, 0, stub.text.get());
                if (!stub.quality || stub.disabled || fault.equals("physical_gate")) assertEquals(fault, 0, stub.visual.get());
            }
        }
    }

    @Test public void newerGenerationInvalidatesFlightAndRejectsReplayOfPreviousGeneration() throws Exception {
        var stub = new Stub();
        stub.release = new CountDownLatch(1);
        try (var service = new Phase2ReviewService(stub)) {
            var old = input(1, 1, "old", AnomalyEvent.Type.OCCLUSION_RELINK, true, false);
            var first = service.submit(old);
            assertTrue(stub.entered.await(2, TimeUnit.SECONDS));
            var second = service.submit(input(1, 2, "new", AnomalyEvent.Type.OCCLUSION_RELINK, true, false));
            assertEquals("stale_generation", first.get().review().path("reason").asText());
            assertEquals("stale_generation", service.submit(old).get().review().path("reason").asText());
            stub.release.countDown();
            assertEquals("support", second.get(3, TimeUnit.SECONDS).review().path("vlm").path("verdict").asText());
            assertEquals(1, stub.peak.get());
        }
    }

    @Test public void asynchronousTextDiscardsAnAdvisoryPastSixSecondDeadline() throws Exception {
        var stub = new Stub() {
            @Override public JsonNode advise(JsonNode evidence, long deadline) throws Exception {
                entered.countDown();
                Thread.sleep(6_300);
                return super.advise(evidence, deadline);
            }
        };
        try (var service = new Phase2ReviewService(stub)) {
            var late = service.submit(input(1, 0, "late_text", AnomalyEvent.Type.VISION_ONLY, false, true));
            assertTrue(stub.entered.await(2, TimeUnit.SECONDS));
            var answer = late.get(7, TimeUnit.SECONDS);
            assertEquals("budget_timeout", answer.review().path("reason").asText());
            assertFalse(answer.review().has("suggestion"));
            assertNull(answer.command());
            assertEquals(0, stub.visual.get());
        }
    }

    @Test public void wallTimeoutKeepsSlotUntilPhysicalExitAndDiscardsLateReply() throws Exception {
        var stub = new Stub();
        stub.late = true;
        try (var service = new Phase2ReviewService(stub)) {
            var first = service.submit(input(1, 1, "late", AnomalyEvent.Type.OCCLUSION_RELINK, true, false));
            assertTrue(stub.entered.await(1, TimeUnit.SECONDS));
            var queued = service.submit(input(2, 1, "queued", AnomalyEvent.Type.OCCLUSION_RELINK, true, false));
            assertEquals("budget_timeout", first.get(4, TimeUnit.SECONDS).review().path("reason").asText());
            assertEquals("budget_timeout", queued.get(4, TimeUnit.SECONDS).review().path("reason").asText());
            assertEquals(1, stub.visual.get());
            assertEquals(1, stub.peak.get());
        }
    }
}
