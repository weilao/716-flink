package cn.ship716.nav.agent;



import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import com.fasterxml.jackson.databind.node.ObjectNode;

import cn.ship716.nav.fusion.EvidenceRingBuffer.Evidence;

import cn.ship716.nav.fusion.LateRadarAssociation;

import java.net.http.HttpTimeoutException;

import java.util.*;



/** Per-review audit, including skipped calls and failed model attempts. */
@JsonIgnoreProperties(ignoreUnknown = true)

final class ReviewRecord {

    private final String action;

    final Set<String> tools = new LinkedHashSet<>();

    final ObjectNode evidence = NavigationReviewAgent.JSON.createObjectNode();

    ModelRouter.Result llm;

    KeyframeCropTool.Comparison visual;

    final Map<Long, List<Evidence>> snapshots = new HashMap<>();

    final Map<String, MotionProjectionTool.Check> physics = new TreeMap<>();

    final Map<String, Evidence> feasible = new TreeMap<>();

    final Map<String, Double> visualScores = new TreeMap<>();
    final Set<String> verifiedVisualCandidates = new TreeSet<>();
    final Map<String, KeyframeCropTool.Match> multiFrameMatches = new TreeMap<>();

    String windowId;
    String canonicalEntityId;
    String quadrant;
    final Map<String, Long> expectedEntityVersions = new TreeMap<>();
    final Map<String, Long> observationUs = new TreeMap<>();
    Long windowStartUs;
    Long windowEndUs;
    Long expiresAtUs;
    String revisionId;
    boolean pendingFallback;
    boolean coalesced;
    boolean cooldownBypassed;
    final Map<String, Double> toolLatencyMs = new TreeMap<>();

    void addToolLatency(String tool, long startedNs) {
        double elapsedMs = (System.nanoTime() - startedNs) / 1_000_000.0;
        toolLatencyMs.merge(tool, elapsedMs, Double::sum);
        NavigationReviewAgent.recordToolTiming(tool, elapsedMs);
    }

    boolean confirmedLoss;

    LateRadarAssociation.Match lateMatch;

    boolean vlmAttempted;

    String vlmAttemptReason;

    String vlmError;

    private JsonNode scoredVlm;



    void startVisualAttempt() {

        vlmAttempted = true;

        vlmAttemptReason = "compare_attempted";

        vlmError = null;

    }



    void failVisualAttempt(Exception ex) {

        if (!vlmAttempted) return;

        vlmAttemptReason = ex instanceof KeyframeCropTool.CompareFailure failure ? failure.reason

                : ex instanceof HttpTimeoutException ? "timeout" : ex.getClass().getSimpleName();

        String message = Objects.toString(ex.getMessage(), "");

        vlmError = message.isBlank() ? ex.getClass().getSimpleName() : message.substring(0, Math.min(400, message.length()));

    }



    void captureVisual(KeyframeCropTool.Comparison comparison) {

        visual = comparison;

        var details = comparison.details();

        var top = details.get(comparison.top1Id());

        var scored = realScore(top) ? top : details.values().stream().filter(ReviewRecord::realScore).findFirst().orElse(null);

        if (scored != null) scoredVlm = scored;

        var failed = failedVlm(top) ? top : details.values().stream().filter(ReviewRecord::failedVlm).findFirst().orElse(null);

        var detail = failed != null ? failed : scored != null ? scored : top;

        if (detail != null) {

            vlmAttemptReason = detail.path("vlm_reason").asText(scored != null ? "ok" : "compare_attempted");

            vlmError = detail.path("vlm_error").asText(failed != null ? vlmAttemptReason : null);

        }

    }



    private static boolean failedVlm(JsonNode detail) {

        if (detail == null) return false;

        String reason = detail.path("vlm_reason").asText();

        return "timeout".equals(reason) || "VlmError".equals(reason) || detail.path("vlm_error").isTextual();

    }



    private static boolean realScore(JsonNode detail) {

        if (detail == null || failedVlm(detail) || !detail.path("vlm_used").asBoolean()) return false;

        var score = detail.path("vlm_score");

        return score.isNumber() && score.asDouble() >= 0 && score.asDouble() <= 1;

    }



    ReviewRecord(String action) {

        this.action = action;

    }



    void writeTo(ObjectNode row) {

        row.put("window_id", windowId).put("canonical_entity_id", canonicalEntityId).put("quadrant", quadrant)
                .put("window_start_us", windowStartUs).put("window_end_us", windowEndUs)
                .put("revision_id", revisionId).put("pending_fallback", pendingFallback).put("coalesced", coalesced)
                .put("cooldown_bypassed", cooldownBypassed);
        if (expiresAtUs != null) row.put("expires_at_us", expiresAtUs);
        row.set("tool_latency_ms", NavigationReviewAgent.JSON.valueToTree(toolLatencyMs));
        row.set("expected_entity_versions", NavigationReviewAgent.JSON.valueToTree(expectedEntityVersions));
        row.set("observation_us", NavigationReviewAgent.JSON.valueToTree(observationUs));
        row.put("action_name", action);

        if (!row.has("decision")) row.put("decision", "ABSTAIN");

        if (!row.has("rationale")) row.put("rationale", "");

        row.set("tools_invoked", NavigationReviewAgent.JSON.valueToTree(tools));

        var calls = llm == null ? java.util.List.<ModelRouter.Call>of() : llm.calls();

        row.put("llm_invoked", !calls.isEmpty());

        if (calls.isEmpty()) {

            row.putNull("llm_model").putNull("llm_tier").putNull("llm_latency_ms");

        } else {

            var last = calls.get(calls.size() - 1);

            row.put("llm_model", last.model()).put("llm_tier", ModelRouter.FOURTEEN.equals(last.model()) ? "14B" : "7B")

                    .put("llm_latency_ms", calls.stream().mapToLong(ModelRouter.Call::latency).sum());

            row.set("llm_calls", NavigationReviewAgent.JSON.valueToTree(calls));

        }

        if (llm != null && llm.error() != null) row.put("llm_error", llm.error());

        if (llm != null && llm.advice() != null) row.set("llm_advice", NavigationReviewAgent.JSON.valueToTree(llm.advice()));



        row.put("vlm_invoked", vlmAttempted).put("vlm_used", scoredVlm != null);

        row.putNull("vlm_model").putNull("vlm_score").putNull("vlm_latency_ms");

        if (scoredVlm != null) for (String key : List.of("vlm_model", "vlm_score", "vlm_latency_ms")) {

            if (scoredVlm.has(key)) row.set(key, scoredVlm.get(key));

        }

        row.put("vlm_reason", vlmAttemptReason).put("vlm_error", vlmError);

        row.set("evidence", evidence);

    }

}

