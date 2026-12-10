package cn.ship716.nav.agent;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import cn.ship716.nav.contract.AnomalyEvent;
import cn.ship716.nav.contract.RevisionCommand;
import java.util.*;

/** Advisory text-only review. Models cannot add candidates or bypass deterministic gates. */
public final class StructuredReviewModelClient {
    private static final ObjectMapper JSON = new ObjectMapper();
    public record Decision(String decision, String canonicalTrackId, List<String> citedEvidence,
                           double confidence, String reason) {
        static Decision abstain(String reason) { return new Decision("abstain", null, List.of(), 0, reason); }
    }

    private static final Set<String> ACTIONS = Set.of(RevisionCommand.MERGE_ENTITY, RevisionCommand.SPLIT_ENTITY,
            RevisionCommand.REJECT_FALSE_TRACK, RevisionCommand.SET_MODALITY_TRUST, RevisionCommand.BLIND_ZONE_ASSESS,
            "RELINK", "NOTE", "PENDING", "ABSTAIN");

    public record Proposal(String decision, String candidateTrackId, double minimumConfidence,
                           List<String> evidenceRefs) {
        public Proposal {
            if (!ACTIONS.contains(decision) || !(minimumConfidence > 0 && minimumConfidence <= 1)) {
                throw new IllegalArgumentException("Invalid review proposal");
            }
            evidenceRefs = List.copyOf(new LinkedHashSet<>(evidenceRefs));
        }
    }

    public record Request(AnomalyEvent.Type type, String windowId, Map<String, Long> snapshotVersions,
                          JsonNode toolEvidence, Proposal proposal) {
        public Request {
            Objects.requireNonNull(type);
            snapshotVersions = snapshotVersions == null ? Map.of() : Map.copyOf(snapshotVersions);
        }
    }

    static final String STRUCTURED_PROMPT = "Verify the supplied proposal using the anomaly family, four-quadrant state, windowId, snapshot versions, FusionConfig operation-specific confidence gates, and tool outputs from TrajectoryRadarTool, KeyframeCropTool and MotionProjectionTool.Ranking. Preserve ranking windowId, hardGateReason, topMargin and evidenceRefs. "
            + "Decide in this order: reject a false track, resolve entity identity, then assess modality trust. "
            + "When both modalities lack support, only blind-zone assessment is eligible. Never override a physical "
            + "hard gate with appearance or merge on a radar neighbor alone. Return one JSON object with decision "
            + "(the proposed action, PENDING or ABSTAIN), candidate_track_id, cited_evidence (supplied references), "
            + "confidence (0 to 1), and reason. Use PENDING when evidence is incomplete or ambiguous.";

    public Decision review(String url, Request request, long deadlineNs) {
        if (request.proposal() == null) return pending("insufficient_evidence");
        if (url == null || url.isBlank()) return pending("llm_not_configured");
        try {
            var properties = Map.of("decision", Map.of("enum", List.of(request.proposal().decision(), "PENDING", "ABSTAIN")),
                    "candidate_track_id", Map.of("type", List.of("string", "null")),
                    "cited_evidence", Map.of("type", "array", "items", Map.of("type", "string")),
                    "confidence", Map.of("type", "number"), "reason", Map.of("type", "string"));
            String text = request(url, STRUCTURED_PROMPT, request, properties, deadlineNs);
            return System.nanoTime() >= deadlineNs ? pending("slow_timeout") : parse(text, request);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return pending("llm_interrupted");
        } catch (Exception e) {
            return pending("llm_unavailable_or_invalid");
        }
    }

    static Decision pending(String reason) { return new Decision("PENDING", null, List.of(), 0, reason); }

    static Decision parse(String text, Request request) throws Exception {
        JsonNode row = strictJson(text);
        var candidate = row.path("candidate_track_id");
        var confidence = row.path("confidence");
        var reason = row.path("reason");
        var citations = row.path("cited_evidence");
        double score = confidence.asDouble(Double.NaN);
        if (!row.isObject() || row.size() != 5 || !row.path("decision").isTextual()
                || !(candidate.isTextual() || candidate.isNull()) || !confidence.isNumber()
                || !(score >= 0 && score <= 1) || !reason.isTextual() || reason.asText().isBlank()
                || reason.asText().length() > 700 || !citations.isArray()) {
            throw new IllegalArgumentException("Invalid structured review response");
        }
        var refs = new LinkedHashSet<String>();
        for (var ref : citations) {
            if (!ref.isTextual() || ref.asText().isBlank() || !refs.add(ref.asText())) {
                throw new IllegalArgumentException("Invalid evidence reference");
            }
        }
        String decision = row.path("decision").asText();
        if (("PENDING".equals(decision) || "ABSTAIN".equals(decision)) && candidate.isNull()) {
            return new Decision(decision, null, List.of(), score, reason.asText());
        }
        var proposal = request.proposal();
        String id = candidate.textValue();
        if (proposal == null || !proposal.decision().equals(decision)
                || !Objects.equals(proposal.candidateTrackId(), id)
                || request.type() == AnomalyEvent.Type.NEITHER_SUPPORTED && !RevisionCommand.BLIND_ZONE_ASSESS.equals(decision)) {
            return pending("unsupported_action");
        }
        if (score < proposal.minimumConfidence()) return pending("low_confidence");
        if (proposal.evidenceRefs().size() < 2 || !refs.equals(Set.copyOf(proposal.evidenceRefs()))) {
            return pending("insufficient_cited_evidence");
        }
        if ((RevisionCommand.MERGE_ENTITY.equals(decision) || "RELINK".equals(decision))
                && !hasVerifiedIdentity(request.toolEvidence(), id)) return pending("identity_evidence_blocked");
        return new Decision(decision, id, List.copyOf(refs), score, reason.asText());
    }

    private static boolean hasVerifiedIdentity(JsonNode tools, String candidate) {
        if (tools == null || candidate == null) return false;
        var ranking = tools.path("motion_ranking");
        var visual = tools.path("gallery");
        var rank = ranking.path("results");
        var visualScore = visual.path("scores").path(tools.path("candidate_entity_id").asText());
        if (!visual.path("hasUsableVisualEvidence").asBoolean() || !visualScore.isNumber()
                || !(visualScore.asDouble() >= tools.path("minimum_visual_score").asDouble(Double.POSITIVE_INFINITY))
                || !(ranking.path("topMargin").asDouble(-1) >= tools.path("minimum_motion_margin").asDouble(Double.POSITIVE_INFINITY))
                || !candidate.equals(ranking.path("first").path("candidateId").asText())) return false;
        for (var item : rank) {
            if (candidate.equals(item.path("candidateId").asText()) && item.path("qualified").asBoolean()
                    && item.path("hardGateReason").isNull() && item.path("check").path("feasible").asBoolean()) return true;
        }
        return false;
    }

    private static JsonNode strictJson(String text) throws Exception {
        return JSON.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                .with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY).readTree(text);
    }

    public Decision review(String url, String canonical, Map<String, Object> evidence, long deadlineNs) {
        if (url == null || url.isBlank()) return Decision.abstain("llm_not_configured");
        try {
            var system = "Decide only whether to approve the proposed canonical_track_id. "
                    + "Return JSON with decision (approve or abstain), canonical_track_id (or null), cited_evidence "
                    + "(array of supplied evidence keys), confidence (0 to 1), and reason. "
                    + "Cite both physics and visual evidence for approval. Abstain if evidence is incomplete or conflicts.";
            var properties = Map.of("decision", Map.of("enum", List.of("approve", "abstain")),
                    "canonical_track_id", Map.of("type", List.of("string", "null")),
                    "cited_evidence", Map.of("type", "array", "items", Map.of("type", "string")),
                    "confidence", Map.of("type", "number"), "reason", Map.of("type", "string"));
            if (blockedPhysics(evidence.get("physics"))) return Decision.abstain("physical_gate_blocked");
            var answer = strictJson(request(url, system, Map.of("proposed_canonical_track_id", canonical,
                    "evidence", evidence), properties, deadlineNs));
            if (System.nanoTime() >= deadlineNs) return Decision.abstain("slow_timeout");
            String reason = answer.path("reason").asText("");
            double confidence = answer.path("confidence").asDouble(Double.NaN);
            var citations = new ArrayList<String>();
            if (!answer.path("cited_evidence").isArray()) return Decision.abstain("invalid_citations");
            answer.path("cited_evidence").forEach(node -> citations.add(node.asText()));
            if ("approve".equals(answer.path("decision").asText()) && canonical.equals(answer.path("canonical_track_id").asText())
                    && confidence >= 0.8 && confidence <= 1 && answer.path("confidence").isNumber() && !reason.isBlank()
                    && evidence.keySet().containsAll(citations) && citations.containsAll(List.of("physics", "visual"))) {
                return new Decision("approve", canonical, List.copyOf(citations), confidence, reason);
            }
            return Decision.abstain("model_abstained_or_invalid");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return Decision.abstain("llm_interrupted");
        } catch (Exception e) {
            return Decision.abstain("llm_unavailable_or_timeout");
        }
    }

    private static boolean blockedPhysics(Object physics) {
        if (physics == null) return true;
        var node = JSON.valueToTree(physics);
        String value = node.toString();
        return value.contains("velocity_counter_evidence") || value.contains("unreachable_envelope")
                || node.path("feasible").isBoolean() && !node.path("feasible").asBoolean();
    }

    private String request(String url, String prompt, Object input, Map<String, ?> properties, long deadlineNs)
            throws Exception {
        boolean ollama = url.replaceAll("/+$", "").endsWith("/api/chat");
        var messages = List.of(Map.of("role", "system", "content", prompt),
                Map.of("role", "user", "content", JSON.writeValueAsString(input)));
        var schema = Map.of("type", "object", "properties", properties, "required", properties.keySet(),
                "additionalProperties", false);
        var params = new LinkedHashMap<String, Object>();
        params.put("model", System.getenv().getOrDefault("NAV_LLM_MODEL", "qwen2.5"));
        params.put("messages", messages);
        params.put("stream", false);
        if (ollama) {
            params.put("format", schema);
            params.put("options", Map.of("temperature", 0));
        } else {
            params.put("temperature", 0);
            params.put("response_format", Map.of("type", "json_schema", "json_schema",
                    Map.of("name", "navigation_review", "strict", true, "schema", schema)));
        }
        String suffix = ollama ? "/api/chat" : url.replaceAll("/+$", "").endsWith("/v1")
                ? "/chat/completions" : "/v1/chat/completions";
        if (url.replaceAll("/+$", "").endsWith("/chat/completions")) suffix = "/chat/completions";
        var response = JSON.readTree(KeyframeCropTool.post(KeyframeCropTool.endpoint(url, suffix),
                JSON.writeValueAsString(params), System.getenv("NAV_LLM_API_KEY"), deadlineNs));
        return (ollama ? response.path("message") : response.path("choices").path(0).path("message"))
                .path("content").asText();
    }
}
