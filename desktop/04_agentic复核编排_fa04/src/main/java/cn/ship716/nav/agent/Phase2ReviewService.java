package cn.ship716.nav.agent;

import cn.ship716.nav.contract.AnomalyEvent;
import cn.ship716.nav.fusion.EvidenceBundle;
import cn.ship716.nav.fusion.ReviewInput;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.net.http.HttpTimeoutException;
import java.util.*;
import java.util.concurrent.*;

/** A single shared inference slot and one replaceable waiting conflict. Outputs are shadow observations. */
public final class Phase2ReviewService implements AutoCloseable {
    public static final long VLM_MS = 3_000;
    public static final long TEXT_MS = 6_000;
    static final String TEXT = "qwen2.5:14b";
    static final String VLM = "qwen2.5vl:7b";
    private static final Set<String> CUES = Set.of("hull_shape", "paint_pattern", "superstructure", "markings", "deck_layout");
    private static final Set<String> QUALITY_FLAGS = Set.of("border_truncation", "blur", "small_subject",
            "poor_exposure_or_contrast", "view_change", "occluded", "low_detector_confidence");
    private static final Set<String> VERDICTS = Set.of("support", "contradict", "uninformative");
    private static final Set<String> ACTIONS = Set.of("monitor", "verify_radar", "verify_visual", "increase_watch");
    private static final int MAX_REMEMBERED = 512;
    private static final long MINUTE_NS = TimeUnit.MINUTES.toNanos(1);

    interface Backend {
        String version();
        boolean localEnabled();
        default boolean vlmEnabled() { return true; }
        boolean textEnabled();
        KeyframeCropTool.PreparedVisual prepare(EvidenceBundle bundle, long deadline) throws Exception;
        JsonNode compare(KeyframeCropTool.Pair pair, long deadline) throws Exception;
        JsonNode advise(JsonNode evidence, long deadline) throws Exception;
    }

    private record Scope(String scenario, String run, String clip, String subject) {}
    private record Version(long generation, long graphEpoch, long time) implements Comparable<Version> {
        @Override public int compareTo(Version other) {
            int gen = Long.compare(generation, other.generation);
            return gen != 0 ? gen : Long.compare(graphEpoch, other.graphEpoch);
        }
    }
    private record FlightKey(Scope component, long generation, String digest, String modelVersion) {}
    private final class Work {
        final EvidenceBundle evidence;
        final Scope subject, component;
        final Version version;
        final String digest;
        final long admitted = System.nanoTime();
        final boolean visual, text;
        final CompletableFuture<ObjectNode> result = new CompletableFuture<>();
        volatile long start, vlmStart, vlmResponse, textStart, textResponse;
        ScheduledFuture<?> timeout;
        Work(EvidenceBundle evidence, Scope subject, Scope component, Version version, String digest, boolean visual, boolean text) {
            this.evidence = evidence;
            this.subject = subject;
            this.component = component;
            this.version = version;
            this.digest = digest;
            this.visual = visual;
            this.text = text;
        }
        long cutoff() { return admitted + TimeUnit.MILLISECONDS.toNanos(text ? TEXT_MS : VLM_MS); }
    }

    private final Backend backend;
    private final ExecutorService worker = Executors.newSingleThreadExecutor(r -> daemon(r, "fa04-phase2-worker"));
    private final ScheduledThreadPoolExecutor clock = new ScheduledThreadPoolExecutor(1, r -> daemon(r, "fa04-phase2-clock"));
    private final Map<FlightKey, Work> flights = new LinkedHashMap<>();
    private final Map<Scope, Version> revisions = new LinkedHashMap<>();
    private final ArrayDeque<Long> vlmCalls = new ArrayDeque<>(), textCalls = new ArrayDeque<>();
    private Work active, waiting;
    private boolean closed;

    public Phase2ReviewService(String visualUrl, String textUrl, boolean visualEnabled, boolean textEnabled) {
        this(new HttpBackend(visualUrl, textUrl, visualEnabled, textEnabled));
    }
    Phase2ReviewService(Backend backend) {
        this.backend = backend;
        clock.setRemoveOnCancelPolicy(true);
    }

    public synchronized CompletableFuture<NavigationReviewAgent.Answer> submit(ReviewInput input) {
        var b = input.evidenceBundle();
        if (b == null) return CompletableFuture.completedFuture(NavigationReviewAgent.fallback(input, "missing_evidence_bundle"));
        var h = b.hypothesis();
        Scope component = new Scope(b.scenarioId(), b.runId(), b.clipId(), b.conflictComponent());
        Scope subject = new Scope(b.scenarioId(), b.runId(), b.clipId(), h == null ? b.targetId() : h.id());
        var now = System.nanoTime();
        var version = new Version(h == null ? 0 : h.generation(), h == null ? 0 : h.candidateGraphEpoch(), now);
        prune(now);
        boolean visual = h != null && b.physics().stream().anyMatch(EvidenceBundle.Physics::compatible) && backend.localEnabled();
        boolean semantic = b.crossModalConflict() && b.targetId() != null && !b.radar().isEmpty()
                && b.type() != AnomalyEvent.Type.MISSING_EVIDENCE
                && b.type() != AnomalyEvent.Type.LEGACY;
        boolean text = semantic && backend.textEnabled();
        String digest = b.digest();
        var work = new Work(b, subject, component, version, digest, visual, text);
        var previous = revisions.get(subject);
        if (previous != null && version.compareTo(previous) < 0) return terminal(input, work, "stale_generation");
        if (h != null) revisions.put(subject, version);
        if (previous != null && version.compareTo(previous) > 0) {
            if (active != null && active.subject.equals(subject)) finish(active, "stale_generation", null);
            if (waiting != null && waiting.subject.equals(subject)) {
                finish(waiting, "stale_generation", null);
                waiting = null;
            }
        }
        if (closed || b.observedAtUs() >= b.validUntilUs()) return terminal(input, work, "expired");
        if (!visual && !text) return terminal(input, work, semantic || h != null ? "model_or_evidence_disabled" : "routine_no_model");
        var key = new FlightKey(component, version.generation, digest, backend.version());
        var duplicate = flights.get(key);
        if (duplicate != null) return duplicate.result.thenApply(out -> answer(input, out.deepCopy().put("single_flight", true)));
        // A pending relink has a shorter useful lifetime than a text-only advisory.
        // Keep the single model slot and let eligible visual work use the existing waiting slot.
        boolean prioritizesRelink = visual && (waiting == null || !waiting.visual);
        if (active != null && !active.result.isDone() && active.component.equals(component)
                && (active.visual || !prioritizesRelink))
            return terminal(input, work, "component_review_in_flight");
        if (waiting != null && waiting.component.equals(component) && !prioritizesRelink)
            return terminal(input, work, "component_review_queued");
        if (waiting != null && waiting.visual && !visual)
            return terminal(input, work, "visual_review_waiting");
        if (flights.size() >= MAX_REMEMBERED) return terminal(input, work, "dedup_capacity");
        flights.put(key, work);
        work.timeout = clock.schedule(() -> expire(work), Math.max(0, work.cutoff() - System.nanoTime()), TimeUnit.NANOSECONDS);
        if (active == null) start(work);
        else {
            if (waiting != null) finish(waiting, "queue_replaced", null);
            waiting = work;
        }
        return work.result.thenApply(out -> answer(input, out.deepCopy()));
    }

    private CompletableFuture<NavigationReviewAgent.Answer> terminal(ReviewInput input, Work work, String reason) {
        finish(work, reason, null);
        return work.result.thenApply(out -> answer(input, out.deepCopy()));
    }

    private void prune(long now) {
        flights.values().removeIf(w -> w.result.isDone() && now - w.admitted >= MINUTE_NS);
        revisions.values().removeIf(v -> now - v.time >= MINUTE_NS);
        while (revisions.size() >= MAX_REMEMBERED) revisions.remove(revisions.keySet().iterator().next());
    }

    private synchronized void expire(Work work) {
        if (work == waiting) waiting = null;
        finish(work, "budget_timeout", null);
        // The slot stays owned until the backend actually exits. A late response cannot overtake the next task.
    }

    private void start(Work work) {
        active = work;
        worker.execute(() -> run(work));
    }

    private void run(Work work) {
        work.start = System.nanoTime();
        var audit = NavigationReviewAgent.JSON.createObjectNode();
        String status = "evidence_only";
        try {
            if (!work.result.isDone() && work.visual) inspectVisual(work, audit);
            if (!work.result.isDone() && work.text) {
                if (budget(textCalls, 4, work.cutoff())) {
                    work.textStart = System.nanoTime();
                    try {
                        var request = modelEvidence(work, audit);
                        var reply = backend.advise(request, work.cutoff());
                        if (System.nanoTime() < work.cutoff()) {
                            var advice = checkAdvice(reply, request.path("references"));
                            if (advice != null) {
                                audit.set("suggestion", advice);
                                status = "advice_ready";
                            } else {
                                status = "invalid_advice_response";
                            }
                            if (reply != null) audit.put("advice_response_excerpt", excerpt(reply));
                        } else status = "budget_timeout";
                    } catch (Exception failure) {
                        status = failure instanceof HttpTimeoutException ? "budget_timeout" : "advice_unavailable";
                    } finally {
                        work.textResponse = System.nanoTime();
                    }
                } else status = "text_budget_denied";
            }
        } finally {
            synchronized (this) {
                finish(work, System.nanoTime() >= work.cutoff() ? "budget_timeout" : status, audit);
                active = null;
                var next = waiting;
                waiting = null;
                if (!closed && next != null && !next.result.isDone()) start(next);
            }
        }
    }

    private void inspectVisual(Work work, ObjectNode result) {
        long deadline = work.admitted + TimeUnit.MILLISECONDS.toNanos(VLM_MS);
        if (System.nanoTime() >= deadline) {
            result.set("vlm", abstain("visual_budget_elapsed", null));
            return;
        }
        KeyframeCropTool.Pair pair = null;
        try {
            var visual = backend.prepare(work.evidence, deadline);
            result.put("local_status", visual.status());
            result.set("local_matches", NavigationReviewAgent.JSON.valueToTree(visual.matches()));
            var quality = result.putArray("visual_pair_evidence");
            for (String json : visual.pairEvidence()) quality.add(NavigationReviewAgent.JSON.readTree(json));
            pair = visual.representative();
            if (pair == null && "local_informative".equals(visual.status())) {
                var local = visual.matches().stream().filter(m -> "support".equals(m.verdict()))
                        .max(Comparator.comparingDouble(KeyframeCropTool.Match::median)).orElse(null);
                if (local != null) {
                    var support = abstain("local_multicue_support", null);
                    support.put("verdict", "support").put("confidence", local.median())
                            .put("evidence_source", "local_multicue").put("candidate_tracklet_id", local.candidate())
                            .put("usable_pairs", local.usablePairs()).put("similarity_spread", local.spread());
                    support.putArray("visible_cues").add("hull_shape").add("superstructure");
                    result.set("vlm", support);
                } else result.set("vlm", abstain(visual.status(), null));
            } else if (pair == null) {
                result.set("vlm", abstain(visual.status(), null));
            } else if (!backend.vlmEnabled()) {
                result.set("vlm", abstain("model_disabled", pair));
            } else if (!work.result.isDone() && budget(vlmCalls, 10, deadline)) {
                work.vlmStart = System.nanoTime();
                var value = backend.compare(pair, deadline);
                result.set("vlm", System.nanoTime() < deadline ? checkVerdict(value, pair) : abstain("visual_timeout", pair));
            } else result.set("vlm", abstain("visual_budget_denied", pair));
        } catch (Exception failure) {
            result.set("vlm", abstain(failure instanceof HttpTimeoutException ? "visual_timeout" : "visual_unavailable", pair));
        } finally {
            if (work.vlmStart != 0) work.vlmResponse = System.nanoTime();
        }
    }

    private synchronized boolean budget(ArrayDeque<Long> timestamps, int limit, long deadline) {
        long now = System.nanoTime();
        while (!timestamps.isEmpty() && now - timestamps.peekFirst() >= MINUTE_NS) timestamps.removeFirst();
        if (closed || now >= deadline || timestamps.size() >= limit) return false;
        timestamps.addLast(now);
        return true;
    }

    private void finish(Work work, String status, ObjectNode payload) {
        if (work.result.isDone()) return;
        var output = payload == null ? NavigationReviewAgent.JSON.createObjectNode() : payload;
        if (!"advice_ready".equals(status)) output.remove("suggestion");
        if (!output.has("vlm")) output.set("vlm", abstain(status, null));
        var b = work.evidence;
        var h = b.hypothesis();
        output.put("reason", status).put("policy", "phase2_shadow_v1").put("evidence_digest", work.digest)
                .put("conflict_component", b.conflictComponent()).put("observed_at_us", b.observedAtUs())
                .put("valid_until_us", b.validUntilUs()).put("clip_id", b.clipId()).put("target_id", b.targetId());
        output.set("expected_entity_versions", NavigationReviewAgent.JSON.valueToTree(b.entityVersions()));
        output.set("expected_track_versions", NavigationReviewAgent.JSON.valueToTree(b.trackVersions()));
        if (output.has("suggestion")) output.set("advisory_topology", NavigationReviewAgent.JSON.valueToTree(b.advisoryTopology()));
        if (h != null) output.put("hypothesis_id", h.id()).put("generation", h.generation())
                .put("candidate_graph_epoch", h.candidateGraphEpoch());
        var times = output.putObject("stage_elapsed_us");
        times.put("admission", 0).putNull("commit");
        mark(times, "start", work.start, work.admitted);
        mark(times, "vlm_start", work.vlmStart, work.admitted);
        mark(times, "vlm_response", work.vlmResponse, work.admitted);
        mark(times, "text_start", work.textStart, work.admitted);
        mark(times, "text_response", work.textResponse, work.admitted);
        mark(times, "decision", System.nanoTime(), work.admitted);
        work.result.complete(output);
        if (work.timeout != null) work.timeout.cancel(false);
    }

    private static void mark(ObjectNode node, String name, long moment, long start) {
        if (moment == 0) node.putNull(name);
        else node.put(name, TimeUnit.NANOSECONDS.toMicros(moment - start));
    }

    private static NavigationReviewAgent.Answer answer(ReviewInput input, ObjectNode out) {
        var a = input.anomaly();
        out.put("review_id", input.reviewId()).put("attempt_id", input.attemptId())
                .put("scenario_id", a.scenarioId()).put("run_id", a.runId()).put("type", a.type().name())
                .put("event_time_us", a.eventTimeUs()).put("executionStatus", "NO_COMMAND")
                .put("decision", out.has("suggestion") ? "ADVISORY" : "ABSTAIN");
        return new NavigationReviewAgent.Answer(input.attemptId(), a.scenarioId(), a.runId(), null, out);
    }

    private static ObjectNode modelEvidence(Work work, ObjectNode visual) {
        var bundle = work.evidence;
        var evidence = NavigationReviewAgent.JSON.valueToTree(bundle);
        var object = (ObjectNode) evidence;
        object.remove(List.of("crops", "advisoryTopology"));
        object.set("visual", visual.deepCopy());
        var refs = object.putArray("references");
        new TreeSet<>(bundle.radar().stream().map(EvidenceBundle.RadarBinding::sweepId).toList()).forEach(refs::add);
        bundle.crops().stream().map(EvidenceBundle.CropRef::id).distinct().sorted().forEach(refs::add);
        return object;
    }

    static JsonNode checkVerdict(JsonNode value, KeyframeCropTool.Pair pair) {
        if (value == null || !value.isObject() || value.size() != 7
                || !value.path("visible_cues").isArray() || !value.path("quality_flags").isArray()
                || !value.has("confidence") || !VERDICTS.contains(value.path("verdict").asText())
                || !pair.query().id().equals(value.path("query_frame").asText())
                || !pair.candidate().id().equals(value.path("candidate_frame").asText())
                || !boundedText(value.path("reason"), 240)) return abstain("invalid_structured_response", pair);
        String verdict = value.path("verdict").asText();
        var flags = value.path("quality_flags");
        if (flags.size() > QUALITY_FLAGS.size()) return abstain("invalid_quality_flags", pair);
        for (var flag : flags) if (!flag.isTextual() || !QUALITY_FLAGS.contains(flag.asText()))
            return abstain("invalid_quality_flags", pair);
        if ("uninformative".equals(verdict)) {
            var missing = abstain(value.path("reason").asText(), pair);
            missing.set("quality_flags", flags.deepCopy());
            return missing;
        }
        var confidence = value.path("confidence");
        var cues = value.path("visible_cues");
        if (!confidence.isNumber() || !(confidence.asDouble() >= 0 && confidence.asDouble() <= 1)
                || !cues.isArray() || cues.isEmpty() || cues.size() > CUES.size())
            return abstain("insufficient_visible_cues", pair);
        for (var cue : cues) if (!cue.isTextual() || !CUES.contains(cue.asText())) return abstain("invalid_cue", pair);
        var out = abstain(value.path("reason").asText(), pair);
        out.put("verdict", verdict).set("confidence", confidence);
        out.set("quality_flags", flags.deepCopy());
        out.set("visible_cues", cues.deepCopy());
        return out;
    }

    private static ObjectNode abstain(String reason, KeyframeCropTool.Pair pair) {
        var out = NavigationReviewAgent.JSON.createObjectNode().put("verdict", "uninformative").putNull("confidence").put("reason", reason);
        out.putArray("visible_cues");
        out.putArray("quality_flags");
        out.put("query_frame", pair == null ? null : pair.query().id());
        out.put("candidate_frame", pair == null ? null : pair.candidate().id());
        return out;
    }

    private static boolean boundedText(JsonNode value, int limit) {
        return value.isTextual() && !value.asText().isBlank() && value.asText().length() <= limit;
    }

    private static String excerpt(JsonNode reply) {
        String content = reply.isTextual() ? reply.asText() : reply.toString();
        return content.substring(0, Math.min(content.length(), 2048));
    }

    static ObjectNode checkAdvice(JsonNode value, JsonNode allowed) {
        if (value != null && value.isObject() && value.has("concise_advisory_text")) {
            // Older JSON-mode responses can spell out the field described by the prompt.
            if (value.has("advice") && !value.path("advice").equals(value.path("concise_advisory_text"))) return null;
            var normalized = ((ObjectNode) value).deepCopy();
            normalized.set("advice", normalized.remove("concise_advisory_text"));
            value = normalized;
        }
        if (value == null || !value.isObject() || !ACTIONS.contains(value.path("action").asText())
                || !boundedText(value.path("conflict"), 200) || !boundedText(value.path("missing_observation"), 160)
                || !boundedText(value.path("advice"), 180)) return null;
        var refs = value.path("support_refs");
        if (!refs.isArray() || refs.isEmpty() || refs.size() > 4) return null;
        var valid = new HashSet<String>();
        allowed.forEach(ref -> valid.add(ref.asText()));
        for (var ref : refs) if (!ref.isTextual() || !valid.contains(ref.asText())) return null;
        var output = NavigationReviewAgent.JSON.createObjectNode();
        for (String key : List.of("action", "conflict", "missing_observation", "advice", "support_refs")) output.set(key, value.get(key).deepCopy());
        return output;
    }

    private static Thread daemon(Runnable task, String name) {
        var thread = new Thread(task, name);
        thread.setDaemon(true);
        return thread;
    }

    @Override public synchronized void close() {
        closed = true;
        if (waiting != null) finish(waiting, "service_closed", null);
        if (active != null) finish(active, "service_closed", null);
        waiting = null;
        worker.shutdownNow();
        clock.shutdownNow();
    }

    private record HttpBackend(String visualUrl, String textUrl, boolean visual, boolean text) implements Backend {
        public String version() { return VLM + "/" + TEXT + "/phase2-shadow-v1"; }
        public boolean localEnabled() { return visualUrl != null && !visualUrl.isBlank(); }
        public boolean vlmEnabled() { return visual; }
        public boolean textEnabled() { return text && textUrl != null && !textUrl.isBlank(); }
        public KeyframeCropTool.PreparedVisual prepare(EvidenceBundle bundle, long deadline) throws Exception {
            return new KeyframeCropTool().prepare(visualUrl, bundle, deadline);
        }
        public JsonNode compare(KeyframeCropTool.Pair pair, long deadline) throws Exception {
            long ms = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
            if (ms <= 0) throw new HttpTimeoutException("Visual budget elapsed");
            var body = Map.of("query", KeyframeCropTool.cropSpec(pair.query()), "candidate", KeyframeCropTool.cropSpec(pair.candidate()),
                    "model_version", VLM, "budget_ms", ms);
            var reply = parse(KeyframeCropTool.post(KeyframeCropTool.endpoint(visualUrl, "/evidence/vlm"),
                    NavigationReviewAgent.JSON.writeValueAsString(body), null, deadline));
            if (reply instanceof ObjectNode envelope && envelope.path("backend").isTextual()
                    && envelope.path("inference_ms").isNumber() && envelope.has("run_id")) {
                envelope.remove(List.of("backend", "inference_ms", "run_id"));
            }
            return reply;
        }
        public JsonNode advise(JsonNode evidence, long deadline) throws Exception {
            String system = "Review the supplied maritime sensor conflict. Return exactly the five JSON keys in the schema. "
                    + "Use one action enum, cite one to four exact input references, and keep each text field to one short sentence. "
                    + "The advice field is the suggested observation for the operator. Identity and risk state are read-only. "
                    + "Do not give manoeuvre commands or request tools.";
            var request = Map.of("model", TEXT, "messages", List.of(Map.of("role", "system", "content", system),
                            Map.of("role", "user", "content", evidence.toString())), "max_tokens", 256, "temperature", 0,
                    "response_format", Map.of("type", "json_schema", "json_schema", Map.of(
                            "name", "navigation_advice", "strict", true, "schema", adviceSchema(evidence.path("references")))));
            var response = parse(KeyframeCropTool.post(KeyframeCropTool.endpoint(textUrl, "/chat/completions"),
                    NavigationReviewAgent.JSON.writeValueAsString(request), System.getenv("LLM_API_KEY"), deadline));
            var choice = response.path("choices").path(0);
            var content = choice.path("message").path("content");
            if (!content.isTextual() || !"stop".equals(choice.path("finish_reason").asText("stop"))) return content;
            try {
                return parse(content.asText());
            } catch (com.fasterxml.jackson.core.JsonProcessingException malformed) {
                return content;
            }
        }

        private static Map<String, Object> adviceSchema(JsonNode references) {
            var properties = new LinkedHashMap<String, Object>();
            properties.put("action", Map.of("type", "string", "enum", new TreeSet<>(ACTIONS)));
            properties.put("conflict", Map.of("type", "string", "minLength", 1, "maxLength", 200));
            properties.put("support_refs", Map.of("type", "array", "minItems", 1, "maxItems", 4,
                    "items", Map.of("type", "string", "enum", references)));
            properties.put("missing_observation", Map.of("type", "string", "minLength", 1, "maxLength", 160));
            properties.put("advice", Map.of("type", "string", "minLength", 1, "maxLength", 180));
            return Map.of("type", "object", "additionalProperties", false, "properties", properties,
                    "required", List.copyOf(properties.keySet()));
        }

        private static JsonNode parse(String content) throws Exception {
            return NavigationReviewAgent.JSON.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY).readTree(content);
        }
    }
}
