package cn.ship716.nav.agent;



import cn.ship716.nav.contract.*;

import cn.ship716.nav.fusion.EvidenceRingBuffer.Evidence;

import cn.ship716.nav.fusion.ReviewInput;
import cn.ship716.nav.fusion.EvidenceBundle;

import com.fasterxml.jackson.databind.JsonMappingException;

import com.fasterxml.jackson.databind.JsonNode;

import com.fasterxml.jackson.databind.ObjectMapper;

import com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.flink.agents.api.*;

import org.apache.flink.agents.api.agents.Agent;

import org.apache.flink.agents.api.annotation.Action;

import org.apache.flink.agents.api.annotation.ChatModelConnection;
import org.apache.flink.agents.api.chat.model.BaseChatModelSetup;

import org.apache.flink.agents.api.annotation.ChatModelSetup;

import org.apache.flink.agents.api.resource.ResourceDescriptor;

import org.apache.flink.agents.api.resource.ResourceType;

import org.apache.flink.agents.api.tools.Tool;

import org.apache.flink.agents.api.tools.ToolParameterSource;

import org.apache.flink.agents.api.tools.ToolResponse;

import org.apache.flink.agents.api.annotation.ToolParam;

import java.util.concurrent.TimeUnit;

import org.apache.flink.agents.integrations.chatmodels.openai.OpenAICompletionsConnection;

import org.apache.flink.agents.integrations.chatmodels.openai.OpenAICompletionsSetup;

import org.apache.flink.agents.api.context.RunnerContext;

import org.apache.flink.api.java.tuple.Tuple3;

import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;

import static cn.ship716.nav.contract.RevisionCommand.*;

import java.util.*;



public final class NavigationReviewAgent extends Agent {

    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(NavigationReviewAgent.class);

    static final String HISTORICAL_REPLAY = "navigation.fixture.historical-review";

    static final String SESSION = "navigation.local-session";

    static final ObjectMapper JSON = new ObjectMapper();





    public static final String DISTRIBUTED_CONFIG = "navigation.cluster.fusion-config";

    public static final String DISTRIBUTED_VISUAL_URL = "navigation.cluster.visual-url";

    public static final String DISTRIBUTED_LLM_URL = "navigation.cluster.llm-url";

    public static final String DISTRIBUTED_LLM_CONFIGURED = "navigation.cluster.llm-configured";

    public static final String DISTRIBUTED_VLM_CONFIGURED = "navigation.cluster.vlm-configured";

    private static final String TRAJECTORY_TOOL = "TrajectoryRadarTool";

    private static final String MOTION_TOOL = "MotionProjectionTool";

    private static final String CROP_TOOL = "KeyframeCropTool";



    public NavigationReviewAgent() {}



    public NavigationReviewAgent(String apiBaseUrl) {

        if (apiBaseUrl != null && !apiBaseUrl.isBlank()) {

            addResource("reviewConnection", ResourceType.CHAT_MODEL_CONNECTION, connection(apiBaseUrl));

        }

    }



    @ChatModelConnection

    public static ResourceDescriptor reviewConnection() {

        return connection(System.getProperty("api_base_url", System.getenv().getOrDefault("api_base_url",

                System.getenv().getOrDefault("NAV_REVIEW_LLM_URL", "http://127.0.0.1:18190/v1"))));

    }



    private static ResourceDescriptor connection(String apiBaseUrl) {

        return ResourceDescriptor.Builder.newBuilder(OpenAICompletionsConnection.class.getName())

                .addInitialArgument("api_key", "ollama").addInitialArgument("api_base_url", apiBaseUrl)

                .addInitialArgument("timeout", 35.0).addInitialArgument("max_retries", 0).build();

    }



    @ChatModelSetup

    public static ResourceDescriptor reviewChatModel7b() {

        return ResourceDescriptor.Builder.newBuilder(OpenAICompletionsSetup.class.getName())

                .addInitialArgument("connection", "reviewConnection").addInitialArgument("model", "qwen2.5:7b")

                .addInitialArgument("temperature", 0.0).addInitialArgument("max_tokens", 256).build();

    }



    @ChatModelSetup

    public static ResourceDescriptor reviewChatModel14b() {

        return ResourceDescriptor.Builder.newBuilder(OpenAICompletionsSetup.class.getName())

                .addInitialArgument("connection", "reviewConnection").addInitialArgument("model", "qwen2.5:14b")

                .addInitialArgument("temperature", 0.0).addInitialArgument("max_tokens", 256).build();

    }



    static final String REVIEW_CONTEXT = "review_context";

    private static final ThreadLocal<Invocation> INVOCATION = new ThreadLocal<>();

    private record Invocation(String contextJson, ReviewRecord record, RunState run) {}

    private record ToolContext(ReviewInput input, FusionConfig cfg, String visualUrl, long deadlineNs,
                               boolean visualConfigured) {}



    private static ToolContext decode(String json) throws Exception {

        var context = JSON.readValue(json, ToolContext.class);

        if (System.nanoTime() >= context.deadlineNs()) throw new HttpTimeoutException("Review budget exhausted");

        return context;

    }



    private static ReviewRecord audit(String json) {

        var invocation = INVOCATION.get();

        return invocation != null && invocation.contextJson().equals(json) ? invocation.record() : new ReviewRecord("tool");

    }



    @org.apache.flink.agents.api.annotation.Tool(description = "Inspect track history, radar returns and persistent radar loss")

    public static ToolResponse TrajectoryRadarTool(

            @ToolParam(name = "focus_track_id", required = false, defaultValue = "\"\"",

                    description = "Current or candidate track ID; omit for the current track") String focusTrackId,

            @ToolParam(name = REVIEW_CONTEXT, injected = true, source = ToolParameterSource.SENSORY_MEMORY,

                    key = REVIEW_CONTEXT) String contextJson) throws Exception {

        var context = decode(contextJson);

        var input = context.input();

        var a = input.anomaly();

        var trajectory = new TrajectoryRadarTool();

        var record = audit(contextJson);

        var snapshot = snapshot(record, trajectory, input, a.eventTimeUs());

        String focus = focusTrackId.isBlank() ? a.targetId() : focusTrackId.trim();

        if (!Objects.equals(focus, a.targetId()) && !input.candidateVersions().containsKey(focus)) {

            return toolResult(Map.of("error", "unknown_track"));

        }

        var history = trajectory.trajectory(snapshot, focus, a.eventTimeUs());

        var target = trajectory.trajectory(snapshot, a.targetId(), a.eventTimeUs());

        record.confirmedLoss = a.expectedVersion() != null && TrajectoryRadarTool.activeAndMissing(target);

        var facts = JSON.createObjectNode().put("focus_track_id", focus)

                .put("trajectory_points", history.points().size()).put("radar_clusters", history.radar().size())

                .put("confirmed_persistent_loss_with_active_red", record.confirmedLoss);

        if (target.lastObserved() != null) facts.put("query_frame_index", target.lastObserved().frameIndex());

        var points = facts.putArray("recent_points");

        history.points().stream().skip(Math.max(0, history.points().size() - 3L)).forEach(e ->

                points.addObject().put("frame_index", e.frameIndex()).put("event_time_us", e.track().eventTimeUs())

                        .put("x_px", e.track().centerX()).put("y_px", e.track().centerY())

                        .put("missed_frames", e.track().missedFrames())

                        .put("radar_status", e.radarStatus()).put("active_red", e.activeRedAlert()));

        var radar = facts.putArray("recent_radar");

        history.radar().stream().skip(Math.max(0, history.radar().size() - 3L)).forEach(c ->

                radar.addObject().put("event_time_us", c.radarSweepTimeUs()).put("range_m", c.rangeM())

                        .put("point_count", c.pointCount()).put("radial_velocity_mps",

                                c.compVelocityMps() != null ? c.compVelocityMps() : c.dopplerMps()));

        var candidates = facts.putObject("candidate_trajectories");

        for (String id : new TreeSet<>(input.candidateVersions().keySet())) {

            var h = trajectory.trajectory(snapshot, id, a.eventTimeUs() - 1);

            var row = candidates.putObject(id).put("trajectory_points", h.points().size()).put("radar_clusters", h.radar().size());

            if (h.lastObserved() != null) row.put("last_frame_index", h.lastObserved().frameIndex())

                    .put("last_observed_us", h.lastObserved().track().eventTimeUs())

                    .put("x_px", h.lastObserved().track().centerX()).put("y_px", h.lastObserved().track().centerY());

        }

        var invocation = INVOCATION.get();
        if (invocation != null && invocation.contextJson().equals(contextJson)) {
            var window = trajectory.inspect(input, invocation.run().radar, context.cfg());
            facts.set("window_history", radarEvidence(window));
        }
        record.evidence.setAll(facts);

        return toolResult(facts);

    }



    @org.apache.flink.agents.api.annotation.Tool(description = "Check candidate motion for relink or find a unique late-radar match")

    public static ToolResponse MotionProjectionTool(

            @ToolParam(name = "candidate_track_ids", required = false, defaultValue = "\"\"",

                    description = "Comma-separated candidate track IDs; omit to check all") String candidateTrackIds,

            @ToolParam(name = REVIEW_CONTEXT, injected = true, source = ToolParameterSource.SENSORY_MEMORY,

                    key = REVIEW_CONTEXT) String contextJson) throws Exception {

        var context = decode(contextJson);

        var input = context.input();

        var a = input.anomaly();

        var record = audit(contextJson);

        var trajectory = new TrajectoryRadarTool();

        var tool = new MotionProjectionTool();

        var facts = JSON.createObjectNode();

        switch (a.type()) {

            case OCCLUSION_RELINK -> {

                var snapshot = snapshot(record, trajectory, input, a.eventTimeUs());

                var query = currentObservation(input, trajectory, snapshot);

                var checks = new TreeMap<String, MotionProjectionTool.Check>();
                var reviewedPriors = new ArrayList<Evidence>();

                for (String id : selected(input, candidateTrackIds)) {

                    if (System.nanoTime() >= context.deadlineNs()) throw new HttpTimeoutException("Review budget exhausted");

                    var prior = trajectory.trajectory(snapshot, id, a.eventTimeUs() - 1).lastObserved();
                    if (prior != null) reviewedPriors.add(prior);

                    var motion = input.evidenceBundle() == null ? null : input.evidenceBundle().physics().stream()
                            .filter(candidate -> id.equals(candidate.candidate())).findFirst().orElse(null);
                    var check = tool.check(query, prior, context.cfg(),
                            motion == null || motion.egoDxPx() == null ? 0 : motion.egoDxPx(),
                            motion == null || motion.egoDyPx() == null ? 0 : motion.egoDyPx());
                    if (motion != null && Set.of("cannot_link", "radial_motion_contradiction", "edge_return_counter_evidence")
                            .contains(Objects.toString(motion.counterEvidence(), "")))
                        check = new MotionProjectionTool.Check(false, motion.counterEvidence(), check.dtUs(),
                                null, null, null, null, null, null, 0);
                    if (check.feasible() && (input.candidateVersions().get(id) == null || prior.track().canonicalTrackId() == null))
                        check = new MotionProjectionTool.Check(false, "missing_candidate_binding", check.dtUs(),
                                null, null, null, null, null, null, 0);

                    checks.put(id, check);

                    record.physics.put(id, check);

                    if (context.cfg().liveIdentityTracking && check.feasible()
                            && motion != null && motion.compatible() && check.physicsScore() >= .70
                            && check.radialResidualM() != null && Math.abs(check.radialResidualM()) <= 2.5
                            && check.projectionResidualPx() != null
                            && prior.track().operatorNumber() != null && prior.track().operatorNumber() > 0
                            && query.cluster() != null && prior.cluster() != null
                            && query.cluster().bearingDeg() != null && prior.cluster().bearingDeg() != null
                            && query.cluster().radarSweepTimeUs() > prior.cluster().radarSweepTimeUs()
                            && check.dtUs() <= context.cfg().visionHoldMaxUs
                            && Math.abs(Math.IEEEremainder(query.cluster().bearingDeg()-prior.cluster().bearingDeg(),360))
                                <= Math.min(12,4+3*check.dtUs()/1e6)) {
                        record.evidence.put("radar_pair",id);
                    }

                    if (check.feasible()) record.feasible.put(id, prior);

                    else record.feasible.remove(id);

                }

                record.evidence.set("motion_ranking", JSON.valueToTree(tool.rank(
                        record.windowId, 0, query, reviewedPriors, context.cfg(), checks)));
                facts.set("physics", JSON.valueToTree(checks));

                record.evidence.set("physics", JSON.valueToTree(record.physics));

            }

            case LATE_RADAR -> {

                var snapshot = snapshot(record, trajectory, input, a.eventTimeUs() + context.cfg().pairingWindowUs);

                var match = tool.lateRadar(input, snapshot, context.cfg());

                record.lateMatch = match;

                facts.put("unique_close_cluster", match != null).put("snapshot_points", snapshot.size());

                if (match != null) facts.put("matched_track_id", match.evidence().track().targetId())

                        .put("radar_sweep_time_us", match.cluster().radarSweepTimeUs())

                        .put("range_m", match.cluster().rangeM()).put("projection_residual_px", match.residualPx());

                record.evidence.setAll(facts);

            }

            case MISSING_EVIDENCE -> facts.put("error", "use_trajectory_radar_for_missing_evidence");

        }

        return toolResult(facts);

    }



    @org.apache.flink.agents.api.annotation.Tool(description = "Compare keyframe crops; call after checking candidate motion")

    public static ToolResponse KeyframeCropTool(

            @ToolParam(name = "candidate_track_ids", required = false, defaultValue = "\"\"",

                    description = "Comma-separated candidate track IDs; omit to use physically feasible candidates") String candidateTrackIds,

            @ToolParam(name = "reason", required = false, defaultValue = "\"\"",

                    description = "Brief reason for comparing these crops") String reason,

            @ToolParam(name = REVIEW_CONTEXT, injected = true, source = ToolParameterSource.SENSORY_MEMORY,

                    key = REVIEW_CONTEXT) String contextJson) throws Exception {

        var context = decode(contextJson);

        var input = context.input();

        var a = input.anomaly();

        var record = audit(contextJson);

        var trajectory = new TrajectoryRadarTool();

        var snapshot = snapshot(record, trajectory, input, a.eventTimeUs());

        var query = currentObservation(input, trajectory, snapshot);

        if (query == null) return toolResult(Map.of("error", "missing_current_observation"));

        var candidates = new TreeMap<String, Evidence>();

        if (candidateTrackIds.isBlank()) candidates.putAll(record.feasible);

        else for (var id : selected(input, candidateTrackIds)) {
            var prior = record.feasible.get(id);
            if (prior != null) candidates.put(id, prior);
        }

        if (candidates.isEmpty()) return toolResult(Map.of("error", "no_physical_candidate"));

        if (record.evidence.has("visual"))
            return toolResult(record.evidence.path("visual"));
        var facts = record.evidence.putObject("visual");

        if (!reason.isBlank()) facts.put("request_reason", reason.substring(0, Math.min(200, reason.length())));

        try {

            var tool = new KeyframeCropTool();
            var bundle = input.evidenceBundle();
            boolean authoritative = bundle != null && bundle.hypothesis() != null;
            boolean liveRelink = authoritative && context.cfg().liveIdentityTracking;
            Long previousMiss = liveRelink ? input.previousLocalMissUs() : null;
            Map<String, KeyframeCropTool.Match> multiFrame = new TreeMap<>();
            KeyframeCropTool.Pair modelPair = null;
            Map<String, KeyframeCropTool.Pair> reviewPairs = Map.of();
            if (authoritative) {
                try {
                    var prepared = tool.prepare(context.visualUrl(), bundle, candidates.keySet(),
                            context.deadlineNs(), previousMiss);
                    facts.put("multi_frame_status", prepared.status());
                    prepared.matches().forEach(match -> multiFrame.put(match.candidate(), match));
                    facts.set("multi_frame", JSON.valueToTree(prepared.matches()));
                    var pairAudit = facts.putArray("crop_quality");
                    for (String value : prepared.pairEvidence()) {
                        var detail = JSON.readTree(value);
                        var row = pairAudit.addObject();
                        for (String field : List.of("query_frame", "candidate_frame", "candidate_track_id",
                                "rejection_reasons", "reason", "local_similarity", "usable", "edge_aligned"))
                            if (detail.has(field)) row.set(field, detail.get(field));
                        for (String side : List.of("query", "candidate")) {
                            var q = detail.path(side + "_quality");
                            var quality = row.putObject(side);
                            for (String field : List.of("effective_subject_area_px", "border_truncation",
                                    "relative_edge_energy", "contrast", "quality_flags"))
                                if (q.has(field)) quality.set(field, q.get(field));
                        }
                    }
                    record.multiFrameMatches.putAll(multiFrame);
                    modelPair = prepared.representative();
                    reviewPairs = prepared.byCandidate();
                } catch (java.io.IOException unavailable) {
                    facts.put("multi_frame_status", unavailable.getClass().getSimpleName());
                }
            }
            KeyframeCropTool.Comparison comparison = null;
            try {
                comparison = tool.compare(context.visualUrl(), a.runId(), query, candidates,
                        context.deadlineNs(), record::startVisualAttempt, authoritative,
                        bundle == null ? List.of() : bundle.crops());
                record.captureVisual(comparison);
                facts.put("elapsed_us", comparison.elapsedUs());
            } catch (java.io.IOException unavailable) {
                if (!authoritative || !multiFrame.keySet().containsAll(candidates.keySet())) throw unavailable;
                record.failVisualAttempt(unavailable);
                facts.put("single_comparison_unavailable", unavailable.getClass().getSimpleName());
            }

            var rows = facts.putArray("candidates");

            for (var id : candidates.keySet()) {

                var consensus = multiFrame.get(id);
                double score = comparison == null ? consensus.median() : comparison.scores().get(id);
                var detail = comparison == null ? null : comparison.details().get(id);
                boolean stable = consensus != null && consensus.usablePairs() >= 2 && consensus.spread() <= .15;
                boolean isolated = consensus != null && consensus.usablePairs() == 1 && consensus.median() >= .94
                        && candidates.size() == 1 && authoritative && !bundle.hypothesis().competing()
                        && record.physics.get(id).physicsScore() >= .75;
                if (stable || isolated) {
                    score = consensus.median();
                    record.verifiedVisualCandidates.add(id);
                }
                if (isolated) {
                    facts.put("unique_high_quality_pair", true);
                }
                if (!authoritative) record.verifiedVisualCandidates.add(id);

                record.visualScores.put(id, score);

                var row = rows.addObject().put("track_id", id).put("visual_score", score)

                        .put("candidate_frame_index", candidates.get(id).frameIndex());
                if (bundle != null) bundle.crops().stream().filter(crop -> id.equals(crop.targetId())).findFirst()
                        .ifPresent(crop -> row.put("representative_frame", crop.id()));

                var physics = record.physics.get(id);

                if (physics != null) row.put("joint_score", joint(context.cfg(), physics, score));

                if (detail != null) row.set("visual_details", detail);

            }
            boolean needsModel = liveRelink && context.cfg().liveVisualChecks;
            // Matching quality alone cannot authorize a merge across a long gap
            // or a competing hypothesis. Only a verified vote can restore eligibility.
            if (needsModel) record.verifiedVisualCandidates.clear();
            var local = authoritative ? authoritativeRelink(context.cfg(), record, bundle)
                    : localRelinkAdvice(context.cfg(), record.visualScores, record.physics, candidateRoots(record, bundle));
            boolean unresolved = local == null || !record.verifiedVisualCandidates.contains(local.candidate());
            if (liveRelink && !context.visualConfigured()) {
                facts.put("identity_check", "model_disabled").put("local_identity_miss", false);
            } else if (liveRelink) {
                long leaseUs = Math.min(context.cfg().relinkReviewLeaseUs,
                        Math.max(0L, input.expiresAtUs() - input.anomaly().eventTimeUs()));
                long identityDeadline = Math.min(context.deadlineNs(),
                        System.nanoTime() + TimeUnit.MICROSECONDS.toNanos(leaseUs));
                reviewLiveIdentity(tool, context.visualUrl(), identityDeadline, bundle, record, facts,
                        reviewPairs, previousMiss, comparison != null || !multiFrame.isEmpty(), unresolved,
                        needsModel, context.cfg().liveSameVesselConfidence, liveMetadata(input, query, "occlusion_relink"));
            } else if (unresolved && modelPair != null) {
                String id = modelPair.candidate().targetId();
                facts.put("model_query_frame", modelPair.query().id())
                        .put("model_candidate_frame", modelPair.candidate().id())
                        .put("model_candidate_track", id);
                try {
                    long limit = Math.min(context.deadlineNs(), System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(3_000));
                    var model = tool.compareOnDemand(context.visualUrl(), modelPair, limit);
                    facts.set("model_comparison", model);
                    double confidence = model.path("confidence").asDouble(0);
                    var cues = new HashSet<String>();
                    model.path("visible_cues").forEach(cue -> cues.add(cue.asText()));
                    if ("support".equals(model.path("verdict").asText()) && confidence >= .90
                            && cues.size() >= 2
                            && record.visualScores.getOrDefault(id, 0d) >= .55) {
                        record.visualScores.merge(id, weightedConfidence(model), (appearance, visual) -> .25 * appearance + .75 * visual);
                        record.verifiedVisualCandidates.add(id);
                    }
                    if ("contradict".equals(model.path("verdict").asText()) && confidence >= .90) {
                        record.visualScores.put(id, 0d);
                        record.verifiedVisualCandidates.remove(id);
                    }
                } catch (InterruptedException ex) {
                    throw ex;
                } catch (Exception unavailable) {
                    facts.put("model_comparison_status", unavailable.getClass().getSimpleName());
                }
            }
            for (var row : rows) {
                String id = row.path("track_id").asText();
                double score = record.visualScores.get(id);
                ((ObjectNode) row).put("visual_score", score)
                        .put("quality_verified", record.verifiedVisualCandidates.contains(id))
                        .put("joint_score", joint(context.cfg(), record.physics.get(id), score));
            }
            var ranked = rankByEntity(record.visualScores, candidateRoots(record, bundle));
            facts.put("top1_id", ranked.get(0).getKey())
                    .put("margin", ranked.get(0).getValue() - (ranked.size() == 1 ? 0 : ranked.get(1).getValue()));

            return toolResult(facts);

        } catch (InterruptedException ex) {

            record.failVisualAttempt(ex);

            Thread.currentThread().interrupt();

            throw ex;

        } catch (Exception ex) {

            record.failVisualAttempt(ex);

            facts.put("error", Objects.toString(record.vlmError, ex.getClass().getSimpleName()));

            return toolResult(facts);

        }

    }



    private static List<Evidence> snapshot(ReviewRecord record, TrajectoryRadarTool trajectory,

                                           ReviewInput input, long cutoff) {

        // Resolve lazily on a real tool call; reuse the same frame provenance within a review.

        return record.snapshots.computeIfAbsent(cutoff, time -> trajectory.snapshot(input, time));

    }



    private static Set<String> selected(ReviewInput input, String ids) {

        var selected = new TreeSet<>(input.candidateVersions().keySet());

        if (!ids.isBlank()) selected.retainAll(Arrays.stream(ids.split(",")).map(String::trim).toList());

        return selected;

    }



    private static Evidence currentObservation(ReviewInput input, TrajectoryRadarTool trajectory, List<Evidence> snapshot) {

        var a = input.anomaly();

        var query = trajectory.trajectory(snapshot, a.targetId(), a.eventTimeUs()).lastObserved();

        return query != null && query.track().eventTimeUs() == a.eventTimeUs() ? query : null;

    }



    static boolean requiresVisualReview(EvidenceBundle bundle, Map<String,Double> scores) {
        var h = bundle.hypothesis();
        if (h.competing() || h.candidates().size() > 1) return true;
        for (var physics : bundle.physics()) {
            if (!physics.compatible() || !h.candidates().contains(physics.candidate())) continue;
            double score = scores.getOrDefault(physics.candidate(), 0d);
            if (physics.gapUs() != null && physics.gapUs() > 800_000 || score >= .68 && score < .90)
                return true;
        }
        return false;
    }

    static Map<String,Object> liveMetadata(ReviewInput input, Evidence trigger, String reason) {
        var a = input.anomaly();
        var meta = new LinkedHashMap<String,Object>();
        meta.put("review_id", input.reviewId());
        meta.put("attempt_id", input.attemptId());
        meta.put("clip_id", a.clipId());
        meta.put("target_id", a.targetId());
        meta.put("trigger_us", a.eventTimeUs());
        meta.put("reason", reason);
        if (trigger != null) {
            meta.put("trigger_frame", trigger.frameIndex());
            if (trigger.track().operatorNumber() != null && trigger.track().operatorNumber() > 0)
                meta.put("operator_number", trigger.track().operatorNumber());
        }
        return meta;
    }

    /** A visual observation is advisory. Identity/risk commands are produced
     * only by the separately versioned and physically checked decision paths. */
    static Answer inspectVessel(ReviewInput input, FusionConfig cfg, String url, long deadline) {
        var a = input.anomaly();
        String detail = a.detail();
        if (!cfg.liveVisualChecks || detail == null || !Set.of("live_visual_cross_modal_conflict",
                "live_visual_vision_only", "live_visual_radar_only", "live_visual_near_50m").contains(detail))
            return fallback(input, "invalid_inspection");
        Evidence trigger = null, photo = null;
        for (var sample : input.history()) {
            var t = sample.track();
            if (!Objects.equals(a.clipId(), t.clipId()) || !Objects.equals(a.targetId(), t.targetId())
                    || !Objects.equals(t.canonicalEntityId(), a.canonicalEntityId())
                    || t.eventTimeUs() > a.eventTimeUs() || a.eventTimeUs() - t.eventTimeUs() > cfg.visionFreshUs)
                continue;
            if (t.eventTimeUs() == a.eventTimeUs()) trigger = sample;
            if (sample.frameRef() != null && sample.bbox() != null && Objects.equals(t.lastVisionUs(), t.eventTimeUs())
                    && (photo == null || t.eventTimeUs() > photo.track().eventTimeUs())) photo = sample;
        }
        if (trigger == null || photo == null || trigger.track().trackPhase() != EntityIdentity.TrackPhase.CONFIRMED)
            return fallback(input, "no_measured_crop");
        String reason = detail.substring("live_visual_".length());
        var meta = liveMetadata(input, trigger, reason);
        meta.put("evidence_frame", photo.frameIndex());
        meta.put("evidence_age_ms", (a.eventTimeUs() - photo.track().eventTimeUs()) / 1_000);
        if (trigger.cluster() != null) meta.put("measured_range_m", trigger.cluster().rangeM());
        var crop = new EvidenceBundle.CropRef(a.targetId(), a.targetId(), a.clipId(),
                photo.track().eventTimeUs(), photo.frameRef(), photo.bbox());
        try {
            long budget = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
            if (budget <= 0) return fallback(input, "inspection_timeout");
            var body = Map.of("live_review", meta, "query", KeyframeCropTool.cropSpec(crop),
                    "budget_ms", budget, "model_version", Phase2ReviewService.VLM);
            var assessment = JSON.readTree(KeyframeCropTool.post(KeyframeCropTool.endpoint(url, "/evidence/inspection"),
                    JSON.writeValueAsString(body), null, deadline));
            if (!assessment.hasNonNull("verdict"))
                return fallback(input, assessment.path("status").asText("inspection_unavailable"));
            var result = answer(input, a.targetId(), null, reason, new ReviewRecord("onVesselInspection"));
            var audit = (ObjectNode) result.review();
            audit.remove(List.of("abstainReason","abstain_reason"));
            audit.put("vlm_invoked", true).put("vlm_used", true).put("vlm_requests", 1)
                    .put("vlm_model", Phase2ReviewService.VLM).put("vlm_reason", reason);
            audit.put("decision", "ADVISORY").put("trigger_frame", trigger.frameIndex())
                    .put("evidence_frame", photo.frameIndex()).set("inspection", assessment);
            return result;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return fallback(input, "inspection_cancelled");
        } catch (Exception unavailable) {
            return fallback(input, "inspection_unavailable");
        }
    }

    static double weightedConfidence(JsonNode result) {
        return result.path("confidence").asDouble(0) * (result.path("quality_flags").isEmpty() ? 1 : .85);
    }

    private static boolean strongSupport(JsonNode result) {
        if (!"support".equals(result.path("verdict").asText())
                || result.path("confidence").asDouble() < .90) return false;
        var cues = new HashSet<String>();
        result.path("visible_cues").forEach(cue -> cues.add(cue.asText()));
        return cues.size() >= 2;
    }

    // Model comparisons are evidence only. A command must still pass relinkDecision
    // and the fusion owner's current topology, motion, radar and exclusivity checks.
    private static void reviewLiveIdentity(KeyframeCropTool tool, String url, long deadline,
            EvidenceBundle bundle, ReviewRecord record, ObjectNode facts,
            Map<String,KeyframeCropTool.Pair> pairs, Long previousMiss, boolean compared, boolean unresolved,
            boolean needsModel, double confidenceFloor, Map<String,Object> meta)
            throws InterruptedException {
        var h = bundle.hypothesis();
        var owners = candidateRoots(record, bundle);
        var eligible = new java.util.TreeSet<String>();
        for (var p : bundle.physics()) if (p.compatible() && h.candidates().contains(p.candidate())
                && record.feasible.containsKey(p.candidate()) && record.visualScores.containsKey(p.candidate()))
            eligible.add(p.candidate());
        boolean multiple = h.candidates().size() > 1;
        boolean comparable = compared && !eligible.isEmpty() && !bundle.crossModalConflict();
        facts.put("local_identity_miss", false).put("historical_candidates", h.candidates().size())
                .put("eligible_candidates", eligible.size());
        if (!unresolved && !needsModel || !comparable) {
            facts.put("identity_check", !unresolved ? "local_match" : "conflict_or_unavailable");
            return;
        }
        // A multi-owner hypothesis is precisely the ambiguity the model should see.
        // One historical owner may already have failed the independent age gate.
        boolean soleOwner = needsModel && !multiple && !h.competing() && eligible.size() == 1;
        if (!multiple && !needsModel && previousMiss == null) {
            facts.put("local_identity_miss", true).put("identity_check", "first_local_miss");
            return;
        }
        var requests = facts.putObject("model_comparisons");
        var supported = new java.util.TreeSet<String>();
        int rejected = 0;
        for (String id : eligible) {
            var pair = pairs.get(id);
            if (pair == null || !bundle.targetId().equals(pair.query().targetId())
                    || !id.equals(pair.candidate().targetId())
                    || pair.query().eventTimeUs() <= pair.candidate().eventTimeUs()
                    || previousMiss != null && pair.query().eventTimeUs() <= previousMiss) continue;
            var audit = requests.putObject(id);
            var verdict = requestVerdict(tool, url, pair, deadline, audit, meta);
            if (eligible.size() == 1) {
                facts.put("model_query_frame", pair.query().id()).put("model_candidate_frame", pair.candidate().id())
                        .put("model_candidate_track", id);
                if (verdict != null) facts.set("model_comparison", verdict);
                else facts.put("model_comparison_status", audit.path("status").asText());
            }
            if (verdict == null) continue;
            if ("contradict".equals(verdict.path("verdict").asText())) {
                record.visualScores.put(id, 0d);
                record.verifiedVisualCandidates.remove(id);
            }
            if (soleOwner ? supportedPair(verdict, confidenceFloor) : strongSupport(verdict)) supported.add(id);
            if ("contradict".equals(verdict.path("verdict").asText())
                    && weightedConfidence(verdict) >= .90)
                rejected++;
        }
        if (previousMiss != null) facts.put("previous_local_miss_us", previousMiss);
        facts.put("local_identity_miss", requests.isEmpty())
                .put("identity_check", requests.isEmpty() ? "no_clear_pair"
                        : multiple ? "qwen_multiple_candidates"
                        : needsModel ? "qwen_uncertain_return" : "qwen_after_two_misses");
        // Never let a partial response, tie or low-quality comparison elect a winner by elimination.
        if (supported.size() != 1 || rejected != eligible.size() - 1) {
            if (supported.size() > 1) {
                var it = supported.iterator();
                String a = it.next(), b = it.next();
                if (!Objects.equals(owners.get(a), owners.get(b))) {
                    var first = pairs.get(a).candidate();
                    var last = pairs.get(b).candidate();
                    if (first.eventTimeUs() > last.eventTimeUs()) {
                        var swap = first; first = last; last = swap;
                    }
                    // Non-simultaneous historic views only. Never union two numbered entities
                    // by transitivity, even if both resemble the current vessel.
                    if (last.eventTimeUs() > first.eventTimeUs()) {
                        var history = facts.putObject("history_comparison");
                        var result = requestVerdict(tool, url, new KeyframeCropTool.Pair(
                                "history", last, first), deadline, history, meta);
                        history.put("possible_duplicate", result != null && strongSupport(result));
                    }
                }
            }
            return;
        }
        String winner = supported.first();
        if (soleOwner) {
            // Preserve the structured score and both image references. The fusion
            // authority checks the owner, graph generation and physical gates again.
            var result = requests.path(winner).path("result");
            record.visualScores.put(winner, result.path("confidence").asDouble());
            record.verifiedVisualCandidates.add(winner);
            facts.put("supported_pair", winner);
            return;
        }
        if (record.visualScores.get(winner) < .55) return;
        double confidence = weightedConfidence(requests.path(winner).path("result"));
        for (var id : eligible) {
            if (id.equals(winner)) {
                record.visualScores.put(id, .25 * record.visualScores.get(id) + .75 * confidence);
                record.verifiedVisualCandidates.add(id);
            } else {
                record.visualScores.put(id, 0d);
                record.verifiedVisualCandidates.remove(id);
            }
        }
    }

    static boolean supportedPair(JsonNode verdict, double floor) {
        return "support".equals(verdict.path("verdict").asText())
                && verdict.path("confidence").isNumber() && verdict.path("confidence").asDouble() >= floor
                && verdict.path("confidence").asDouble() <= 1 && verdict.path("visible_cues").isArray()
                && !verdict.path("visible_cues").isEmpty();
    }

    private static JsonNode requestVerdict(KeyframeCropTool tool, String url, KeyframeCropTool.Pair pair,
                                            long deadline, ObjectNode audit, Map<String,Object> meta) throws InterruptedException {
        audit.put("query_frame", pair.query().id()).put("candidate_frame", pair.candidate().id());
        long start = System.nanoTime();
        if (start >= deadline) {
            audit.put("status", "budget_timeout");
            return null;
        }
        try {
            // A single review may compare several predecessors. Its receipt
            // applies to one selected candidate, never to every comparison.
            var comparison = new LinkedHashMap<>(meta);
            comparison.put("candidate_track_id", pair.candidate().targetId());
            comparison.put("history_only", !Objects.equals(meta.get("target_id"), pair.query().targetId()));
            // All candidate calls share the original review deadline, including retries.
            var result = tool.compareOnDemand(url, pair, deadline, comparison);
            audit.put("status", result.path("reason").asText()).set("result", result);
            return result;
        } catch (InterruptedException interrupted) {
            throw interrupted;
        } catch (Exception failure) {
            audit.put("status", failure.getClass().getSimpleName());
            return null;
        } finally {
            audit.put("elapsed_us", (System.nanoTime() - start) / 1000);
        }
    }

    private static double joint(FusionConfig cfg, MotionProjectionTool.Check physics, double visual) {

        return cfg.relinkPhysicsWeight * physics.physicsScore() + cfg.relinkVisualWeight * visual;

    }

    static ModelRouter.Advice localRelinkAdvice(FusionConfig cfg, Map<String, Double> visualScores,
                                                 Map<String, MotionProjectionTool.Check> physics) {
        return localRelinkAdvice(cfg, visualScores, physics, Map.of());
    }

    private record RelinkDecision(String candidate, double score, double margin, boolean stableUnique,
                                  long gapUs, boolean radar) {}

    private static boolean radarReview(ReviewRecord record, EvidenceBundle bundle, String id) {
        if (bundle == null || bundle.hypothesis() == null || bundle.crossModalConflict()
                || bundle.hypothesis().competing() || !bundle.hypothesis().candidates().equals(List.of(id))
                || record.feasible.size() != 1 || !id.equals(record.evidence.path("radar_pair").asText())) return false;
        var model = record.evidence.path("visual").path("model_comparisons").path(id).path("result");
        return "support".equals(model.path("verdict").asText())
                || "uninformative".equals(model.path("verdict").asText())
                    && !Set.of("timeout","model_busy","model_or_crop_unavailable","invalid_structured_response",
                        "invalid_quality_flags","invalid_cue","insufficient_visible_cues","crop_quality_gate",
                        "visual_timeout").contains(model.path("reason").asText());
    }

    private static RelinkDecision relinkDecision(FusionConfig cfg, ReviewRecord record, EvidenceBundle bundle) {
        var roots = candidateRoots(record, bundle);
        var combined = new TreeMap<String, Double>();
        record.visualScores.forEach((id, visual) -> {
            var check = record.physics.get(id);
            if (check != null && check.feasible()) combined.put(id, joint(cfg, check, visual));
        });
        var ranked = rankByEntity(combined, roots);
        if (ranked.isEmpty()) return null;
        var best = ranked.get(0);
        String id = best.getKey();
        boolean radar = cfg.liveIdentityTracking && radarReview(record,bundle,id);
        if (!record.verifiedVisualCandidates.contains(id) && !radar) return null;
        double appearance = record.visualScores.get(id);
        double margin = best.getValue() - (ranked.size() == 1 ? 0 : ranked.get(1).getValue());
        var consensus = record.multiFrameMatches.get(id);
        var physics = record.physics.get(id);
        long gapUs = bundle.physics().stream().filter(entry -> entry.candidate().equals(id)
                        && entry.gapUs() != null && entry.gapUs() > 0)
                .mapToLong(EvidenceBundle.Physics::gapUs).findFirst().orElse(physics.dtUs());
        int pairs = consensus == null ? 0 : consensus.usablePairs();
        double spread = consensus == null ? 1 : consensus.spread();
        var evidence = record.evidence.path("visual");
        if (cfg.liveIdentityTracking && cfg.liveVisualChecks && !bundle.crossModalConflict()
                && record.feasible.size() == 1 && !bundle.hypothesis().competing()
                && bundle.hypothesis().candidates().equals(List.of(id))
                && id.equals(evidence.path("supported_pair").asText())
                && supportedPair(evidence.path("model_comparison"), cfg.liveSameVesselConfidence)
                && gapUs > 0 && gapUs <= cfg.maxOcclusionGapUs && pairs > 0)
            return new RelinkDecision(id, appearance, margin, false, gapUs, false);
        if (radar && gapUs > 0 && gapUs <= cfg.visionHoldMaxUs) {
            // The visual verdict can veto this branch, but contributes no positive score.
            // Give equal weight to reachability and the independent, unique radar match.
            double confidence = (physics.physicsScore() + 1) / 2;
            if (confidence >= Math.max(cfg.relinkMinJointScore, cfg.mergeRevisionMinConfidence))
                return new RelinkDecision(id, confidence, margin, false, gapUs, true);
        }
        if (!cfg.supportsRelinkAge(gapUs, physics.physicsScore(), appearance, pairs, spread,
                physics.radialResidualM() != null)) return null;
        boolean isolated = ranked.size() == 1 && record.feasible.size() == 1 && !bundle.hypothesis().competing();
        boolean stableUnique = isolated && cfg.supportsUniqueRelink(gapUs, physics.physicsScore(), appearance, pairs, spread);
        boolean corroborated = physics.radialResidualM() != null && physics.radialResidualM() <= 1.0
                && physics.projectionResidualPx() != null && physics.projectionResidualPx() <= 35;
        double consensusCredit = isolated && pairs >= 3 && spread <= (corroborated ? .07 : .12)
                && appearance >= (corroborated ? .85 : .87) && physics.physicsScore() >= .60
                ? (corroborated ? .035 : .018) * Math.max(0, 1 - 4 * FusionConfig.relinkAgeWeight(gapUs)) : 0;
        double confidence = Math.min(1, best.getValue() + (stableUnique ? .045 : consensusCredit));
        if ((!stableUnique && appearance < cfg.relinkMinVisualSim) || margin < .045
                || confidence < Math.max(cfg.relinkMinJointScore, cfg.mergeRevisionMinConfidence)) return null;
        return new RelinkDecision(id, confidence, margin, stableUnique, gapUs, false);
    }

    private static ModelRouter.Advice authoritativeRelink(FusionConfig cfg, ReviewRecord record, EvidenceBundle bundle) {
        var decision = relinkDecision(cfg, record, bundle);
        return decision == null ? null : new ModelRouter.Advice("RELINK", decision.candidate(), decision.score(),
                decision.radar() ? "unique_radar_relink" :
                        decision.stableUnique() ? "consistent_unique_relink" : "verified_joint_relink");
    }

    private static Map<String, String> candidateRoots(ReviewRecord record, EvidenceBundle bundle) {
        var roots = new TreeMap<String, String>();
        record.feasible.forEach((id, evidence) -> {
            var member = bundle == null ? null : bundle.advisoryTopology().get(id);
            String canonical = member == null ? evidence.track().canonicalEntityId() : member.canonicalId();
            roots.put(id, Objects.requireNonNullElse(canonical, id));
        });
        return roots;
    }

    private static List<Map.Entry<String, Double>> rankByEntity(Map<String, Double> scores, Map<String, String> roots) {
        var best = new LinkedHashMap<String, Map.Entry<String, Double>>();
        scores.entrySet().stream()
                .filter(entry -> entry.getKey() != null && entry.getValue() != null
                        && Double.isFinite(entry.getValue()))
                .sorted(Map.Entry.<String, Double>comparingByValue().reversed().thenComparing(Map.Entry::getKey))
                .forEach(entry -> best.putIfAbsent(roots.getOrDefault(entry.getKey(), entry.getKey()), entry));
        return List.copyOf(best.values());
    }

    static ModelRouter.Advice localRelinkAdvice(FusionConfig cfg, Map<String, Double> visualScores,
                                                 Map<String, MotionProjectionTool.Check> physics, Map<String, String> roots) {
        var ranked = rankByEntity(visualScores, roots);
        if (ranked.isEmpty()) return null;
        var best = ranked.get(0);
        var motion = physics.get(best.getKey());
        if (motion == null || !motion.feasible()) return null;
        double runnerUp = ranked.size() > 1 ? ranked.get(1).getValue() : 0;
        double margin = best.getValue() - runnerUp;
        double confidence = joint(cfg, motion, best.getValue());
        if (best.getValue() < cfg.relinkMinVisualSim || margin < cfg.relinkMinVisualMargin
                || confidence < Math.max(cfg.relinkMinJointScore, cfg.mergeRevisionMinConfidence)) return null;
        return new ModelRouter.Advice("RELINK", best.getKey(), confidence,
                "verified_local_physics_visual");
    }



    private static ToolResponse toolResult(Object value) throws Exception {

        return ToolResponse.text(JSON.writeValueAsString(value));

    }



    public record Answer(String attemptId, String scenarioId, String runId, RevisionCommand command, JsonNode review) {}



    @Action(EventType.InputEvent)

    public static void review(InputEvent event, RunnerContext ctx) throws Exception {

        var row=(Tuple3<?,?,?>)event.getInput(); var envelope=JSON.readTree((String)row.f2);

        String kind=envelope.path("kind").asText(), body=envelope.path("body").asText();

        if ("PHASE2_ANSWER".equals(kind)) {
            var observation = JSON.readValue(body, Answer.class);
            if (AnomalyEvent.Type.OCCLUSION_RELINK.name().equals(observation.review().path("type").asText())
                    && envelope.path("review_input").isTextual()) {
                ctx.sendEvent(new OcclusionRelinkEvent(envelope.path("review_input").asText()));
            } else {
                emit(ctx, ctx.getSensoryMemory(), observation);
            }
            return;
        }
        if (Set.of("EXPIRE","RECEIPT","RESULT").contains(kind)) { ctx.sendEvent(new ReviewFeedbackEvent(JSON.writeValueAsString(envelope))); return; }

        var input=JSON.readValue(body,ReviewInput.class);

        switch(input.anomaly().type()) {

            case OCCLUSION_RELINK -> ctx.sendEvent(new OcclusionRelinkEvent(body));

            case MISSING_EVIDENCE -> ctx.sendEvent(new MissingEvidenceEvent(body));

            case LATE_RADAR -> ctx.sendEvent(new LateRadarEvent(body));
            case BOTH_SUPPORTED, VISION_ONLY, RADAR_ONLY, NEITHER_SUPPORTED ->
                    runReview(body, ctx, "onModalityWindow");
            case LEGACY -> runReview(body, ctx, "onLegacyAnomaly");

        }

    }



    @Action(OcclusionRelinkEvent.TYPE)

    public static void onOcclusionRelink(Event event, RunnerContext ctx) throws Exception {

        runReview(event, ctx, "onOcclusionRelink");

    }



    @Action(MissingEvidenceEvent.TYPE)

    public static void onMissingEvidence(Event event, RunnerContext ctx) throws Exception {

        runReview(event, ctx, "onMissingEvidence");

    }



    @Action(LateRadarEvent.TYPE)

    public static void onLateRadar(Event event, RunnerContext ctx) throws Exception {

        runReview(event, ctx, "onLateRadar");

    }



    @Action(ReviewFeedbackEvent.TYPE)

    public static void onFeedback(ReviewFeedbackEvent event,RunnerContext ctx) throws Exception {

        var row = JSON.readTree((String) event.getAttr("body"));
        var memory = ctx.getShortTermMemory();
        var sensory = ctx.getSensoryMemory();
        var states = memory.isExist("review_states")
                ? (ObjectNode) JSON.readTree((String) memory.get("review_states").getValue()) : JSON.createObjectNode();
        var settings = settings(ctx);
        long now = wallUs();
        long cutoff = now - TimeUnit.MILLISECONDS.toMicros(settings.cfg().reviewMemoryTtlMs);
        for (var entries = states.elements(); entries.hasNext();) {
            if (entries.next().path("updated_at_us").asLong() < cutoff) entries.remove();
        }
        var body = JSON.readTree(row.path("body").asText());
        String id = body.path("reviewId").asText();
        switch (row.path("kind").asText()) {
            case "EXPIRE" -> {
                if (!terminal(states.path(id).path("status").asText())) {
                    states.withObjectProperty(id).put("status", "expired").put("updated_at_us", now);
                    String scenario = row.path("scenarioId").asText(body.path("scenarioId").asText());
                    String runId = row.path("runId").asText(body.path("runId").asText());
                    if (!scenario.isBlank() && !runId.isBlank()) {
                        var run = run(settings, scenario, runId);
                        synchronized (run) {
                            run.prune(settings, now);
                            run.states.put(id, new Timed<>("expired", now));
                            closePending(run, id, null);
                        }
                    }
                }
            }
            case "RECEIPT" -> {
                var receipt = JSON.treeToValue(body.path("receipt"), RevisionReceipt.class);
                var previous = states.path(id).path("status").asText();
                var session = "distributed".equals(settings.namespace())
                        ? null : NavigationPipelineJob.session(settings.namespace());
                if (session != null && receipt.finalized() && body.hasNonNull("attemptId")) {
                    session.complete(receipt.scenarioId(), receipt.runId(), body.path("attemptId").asText());
                }
                if (terminal(previous) || receipt.status() == null) break;
                if (terminal(receipt.status()) && receipt.scenarioId() != null && receipt.runId() != null) {
                    if (!recordReceipt(run(settings, receipt.scenarioId(), receipt.runId()), settings, id, receipt, now)) break;
                    if (session != null) session.recordReceipt(receipt);
                }
                states.withObjectProperty(id).put("status", receipt.status()).put("updated_at_us", now).put("reason", receipt.reason());
                sensory.set("receipt", JSON.writeValueAsString(receipt));
            }
            case "RESULT" -> {
                var result = JSON.treeToValue(body, Answer.class);
                id = result.review().path("review_id").asText();
                var state = states.withObjectProperty(id);
                var reportedExpiry = result.review().path("expires_at_us");
                var command = result.command();
                if (!state.hasNonNull("expires_at_us")) {
                    if (reportedExpiry.isIntegralNumber()) state.put("expires_at_us", reportedExpiry.asLong());
                    else if (command != null && command.expiresAtUs() != null) state.put("expires_at_us", command.expiresAtUs());
                }
                if (state.hasNonNull("expires_at_us")) {
                    long firstExpiry = state.path("expires_at_us").asLong();
                    var review = (ObjectNode) result.review().deepCopy();
                    review.put("expires_at_us", firstExpiry);
                    if (command != null && (command.expiresAtUs() == null || command.expiresAtUs() > firstExpiry)) {
                        command = command.withExpiresAtUs(firstExpiry);
                    }
                    result = new Answer(result.attemptId(), result.scenarioId(), result.runId(), command, review);
                }
                if (!terminal(state.path("status").asText())) state.put("updated_at_us", now);
                if (result.command() != null) {
                    String status = state.path("status").asText();
                    var run = run(settings, result.scenarioId(), result.runId());
                    synchronized (run) {
                        var settled = run.states.get(id);
                        if (terminal(status) || settled != null && terminal(settled.value())) {
                            result = blocked(result, "review_expired_or_applied");
                        }
                        emit(ctx, sensory, result);
                        if (result.command() != null) {
                            state.put("status", "awaiting_receipt");
                        }
                    }
                } else emit(ctx, sensory, result);
            }
            default -> { }
        }
        memory.set("review_states", states.toString());
    }

    private record RunKey(String namespace, String scenario, String run) {}
    private record WindowKey(String subject, AnomalyEvent.Type type, String window) {}
    record Risk(long timeUs, boolean close, int severity, boolean degraded, boolean conflict,
                        boolean activeRed, Double quality) {
        boolean escalates(Risk prior) {
            return timeUs >= prior.timeUs && (close && !prior.close || severity > prior.severity
                    || degraded && !prior.degraded || conflict != prior.conflict
                    || prior.activeRed && !activeRed && (degraded || conflict || severity > 0)
                    || quality != null && prior.quality != null && quality < prior.quality - 3.0);
        }
    }
    private record Timed<T>(T value, long wallUs) {}
    private record GalleryEdit(String operation, String primary, String secondary, Set<String> members) {}
    private static final Map<RunKey, RunState> RUNS = new ConcurrentHashMap<>();
    private static final LongAdder ACTIVE = new LongAdder(), PENDING_DEPTH = new LongAdder();
    private static final LongAdder ADMITTED = new LongAdder(), COALESCED = new LongAdder(), BYPASSED = new LongAdder();
    private static final LongAdder TIMEOUTS = new LongAdder(), PENDING_FALLBACKS = new LongAdder();
    private static final LongAdder TOOL_CALLS = new LongAdder();
    private static final java.util.concurrent.atomic.DoubleAdder TOOL_MS = new java.util.concurrent.atomic.DoubleAdder();
    private static final Map<String, Timing> TOOL_TIMINGS = new ConcurrentHashMap<>();
    private static final ThreadLocal<NavigationPipelineJob.Session> TIMING_SESSION = new ThreadLocal<>();
    private static final Map<String, LongAdder> COMMANDS = new ConcurrentHashMap<>(), RECEIPTS = new ConcurrentHashMap<>();

    public record MetricsSnapshot(long activeReviewCount, long pendingDepth, long admittedCount, long coalescedCount,
                                  long cooldownBypassCount, long timeoutCount, long pendingFallbackCount,
                                  long toolInvocationCount, double toolTotalLatencyMs,
                                  Map<String, Long> commandsIssuedByOp, Map<String, Long> terminalReceiptsByStatus) {}

    public static MetricsSnapshot metricsSnapshot() {
        return new MetricsSnapshot(ACTIVE.sum(), PENDING_DEPTH.sum(), ADMITTED.sum(), COALESCED.sum(),
                BYPASSED.sum(), TIMEOUTS.sum(), PENDING_FALLBACKS.sum(), TOOL_CALLS.sum(), TOOL_MS.sum(),
                counts(COMMANDS), counts(RECEIPTS));
    }

    public static NavigationPipelineJob.Session.MetricsSnapshot metricsSnapshot(String sessionToken) {
        return NavigationPipelineJob.session(sessionToken).metricsSnapshot();
    }
    public record ToolTiming(long callCount, double totalLatencyMs, double averageLatencyMs) {}

    static final class Timing {
        private final LongAdder calls = new LongAdder();
        private final java.util.concurrent.atomic.DoubleAdder total = new java.util.concurrent.atomic.DoubleAdder();

        void record(double latencyMs) { total.add(latencyMs); calls.increment(); }
        ToolTiming snapshot() {
            long count = calls.sum();
            double ms = total.sum();
            return new ToolTiming(count, ms, count == 0 ? 0 : ms / count);
        }
    }

    static Map<String, ToolTiming> toolTimingsSnapshot(Map<String, Timing> timings) {
        var snapshot = new TreeMap<String, ToolTiming>();
        timings.forEach((name, timing) -> snapshot.put(name, timing.snapshot()));
        return Collections.unmodifiableMap(snapshot);
    }

    public static Map<String, ToolTiming> toolTimingsSnapshot() { return toolTimingsSnapshot(TOOL_TIMINGS); }

    static void recordToolTiming(String name, double latencyMs) {
        TOOL_CALLS.increment();
        TOOL_MS.add(latencyMs);
        TOOL_TIMINGS.computeIfAbsent(name, ignored -> new Timing()).record(latencyMs);
        var session = TIMING_SESSION.get();
        if (session != null) session.recordToolTiming(name, latencyMs);
    }

    public static void resetMetrics() {
        for (var counter : List.of(ADMITTED, COALESCED, BYPASSED, TIMEOUTS, PENDING_FALLBACKS, TOOL_CALLS)) counter.reset();
        TOOL_MS.reset();
        TOOL_TIMINGS.clear();
        COMMANDS.clear();
        RECEIPTS.clear();
    }

    static Map<String, Long> counts(Map<String, LongAdder> counters) {
        var values = new TreeMap<String, Long>();
        counters.forEach((key, value) -> values.put(key, value.sum()));
        return Collections.unmodifiableMap(values);
    }

    private static final class RunState {
        final RawRadarHistory radar;
        final VisualGallery gallery;
        final Map<WindowKey, Timed<Risk>> windows = new HashMap<>();
        final Map<String, Timed<Risk>> cooldown = new HashMap<>();
        final Map<String, Integer> active = new HashMap<>();
        final Map<String, Timed<String>> states = new HashMap<>();
        final Map<String, Timed<RevisionCommand>> issued = new HashMap<>();
        final Map<String, Timed<GalleryEdit>> galleryEdits = new HashMap<>();
        final Map<List<String>, Timed<Boolean>> seenReceipts = new HashMap<>();
        final Set<List<String>> pendingReceipts = new HashSet<>();
        final Map<String, String> provisional = new HashMap<>();
        final Map<String, Timed<String>> galleryOwners = new HashMap<>();
        final Map<List<Object>, Timed<Boolean>> checkedCrops = new HashMap<>();

        RunState(Settings settings, String scenario, String run) {
            radar = new RawRadarHistory(scenario, run, settings.cfg());
            gallery = new VisualGallery(scenario, run, settings.cfg());
        }

        synchronized void prune(Settings settings, long now) {
            long cutoff = now - TimeUnit.MILLISECONDS.toMicros(settings.cfg().reviewMemoryTtlMs);
            windows.values().removeIf(v -> v.wallUs < cutoff);
            cooldown.values().removeIf(v -> v.wallUs < cutoff);
            states.values().removeIf(v -> v.wallUs < cutoff);
            issued.values().removeIf(v -> v.wallUs < cutoff);
            galleryEdits.values().removeIf(v -> v.wallUs < cutoff);
            seenReceipts.values().removeIf(v -> v.wallUs < cutoff);
            galleryOwners.values().removeIf(v -> v.wallUs < cutoff);
            checkedCrops.values().removeIf(v -> v.wallUs < cutoff);
            pendingReceipts.removeIf(key -> {
                if (states.containsKey(key.get(0))) return false;
                PENDING_DEPTH.decrement();
                return true;
            });
        }
    }

    private static String admit(ReviewInput input, Settings settings, ReviewRecord record, RunState run,
                                String subject, Risk risk) {
        var a = input.anomaly();
        var key = new WindowKey(subject, a.type(), record.windowId);
        synchronized (run) {
            long now = wallUs();
            run.prune(settings, now);
            var state = run.states.get(input.reviewId());
            if (state != null && terminal(state.value)) return "review_expired_or_applied";
            var same = run.windows.get(key);
            var last = run.cooldown.get(subject);
            boolean sameEscalation = same != null && risk.escalates(same.value);
            if (same != null && !sameEscalation) {
                record.coalesced = true;
                COALESCED.increment();
                return "coalesced_window";
            }
            boolean cooling = last != null && risk.timeUs - last.value.timeUs < settings.cooldownUs();
            boolean bypass = cooling && risk.escalates(last.value);
            if (cooling && !bypass) return "review_cooldown";
            if (run.active.getOrDefault(subject, 0) >= settings.concurrency()) return "review_concurrency_limit";
            if (bypass) {
                record.cooldownBypassed = true;
                BYPASSED.increment();
            }
            var admitted = new Timed<>(risk, now);
            run.windows.put(key, admitted);
            run.cooldown.put(subject, admitted);
            run.active.merge(subject, 1, Integer::sum);
            return null;
        }
    }

    static String reviewWindow(ReviewInput input, FusionConfig cfg) {
        var a = input.anomaly();
        long endUs = Objects.requireNonNullElse(a.windowEndUs(), a.eventTimeUs());
        return Objects.requireNonNullElse(a.windowId(), Objects.toString(a.clipId(), "") + ":"
                + Math.floorDiv(endUs, cfg.anomalyWindowUs));
    }

    static String reviewSubject(ReviewInput input) {
        var a = input.anomaly();
        if (a.canonicalEntityId() != null) return a.canonicalEntityId();
        String trackletSubject = scopedHistory(input, a.eventTimeUs()).stream().filter(e -> Objects.equals(a.targetId(), e.track().targetId()))
                .map(Evidence::track).filter(t -> t.trackletIdentity() != null)
                .max(Comparator.comparingLong(TrackState::eventTimeUs))
                .map(t -> "tracklet:" + t.trackletIdentity().trackletId()).orElse(null);
        if (trackletSubject != null) return trackletSubject;
        return scopedHistory(input, a.eventTimeUs()).stream().map(Evidence::track)
                .map(TrackState::canonicalEntityId).filter(Objects::nonNull).reduce((old, latest) -> latest)
                .orElseGet(() -> Objects.toString(a.targetId(), "clip:" + a.clipId()));
    }

    static Risk admissionRisk(ReviewInput input, FusionConfig cfg) {
        return risk(input, scopedHistory(input, input.anomaly().eventTimeUs()), cfg);
    }

    private static Risk risk(ReviewInput input, List<Evidence> history, FusionConfig cfg) {
        var a = input.anomaly();
        var latest = history.isEmpty() ? null : history.get(history.size() - 1);
        var track = latest == null ? null : latest.track();
        boolean degraded = stateIs(a, track, "DEGRADED", "BLIND_DEGRADED");
        boolean conflict = stateIs(a, track, "CROSS_MODAL_CONFLICT");
        int severity = switch (a.type()) {
            case NEITHER_SUPPORTED -> 2;
            case VISION_ONLY, RADAR_ONLY -> 1;
            default -> 0;
        };
        Double quality = latest == null || latest.cluster() == null ? null : latest.cluster().powerDb();
        return new Risk(a.eventTimeUs(), track != null && positive(track.rangeM()) && track.rangeM() < cfg.redAlertRangeM,
                severity, degraded, conflict, latest != null && latest.activeRedAlert(), quality);
    }

    private static boolean stateIs(AnomalyEvent a, TrackState track, String... values) {
        var states = Set.of(values);
        return a.detail() != null && states.contains(a.detail()) || track != null && states.contains(track.modalityState().name());
    }

    private static boolean positive(Double value) {
        return value != null && Double.isFinite(value) && value > 0;
    }

    private static void feedRadar(ReviewInput input, RunState run) {
        run.radar.record(input);
        var a = input.anomaly();
        var sweep = a.radarSweep();
        if (sweep != null && a.type() != AnomalyEvent.Type.LATE_RADAR && input.rawRadar().stream().noneMatch(sample ->
                sample.sweep().eventTimeUs() == sweep.eventTimeUs() && Objects.equals(sample.sweep().clipId(), sweep.clipId()))) {
            var summary = a.unassociatedRadarSummary();
            // Only mark an index unassociated when that classification is present in the input.
            Set<Integer> unknownOrBound = new HashSet<>();
            Set<Integer> unassociated = summary != null && Objects.equals(summary.sweepTimeUs(), sweep.eventTimeUs())
                    ? Set.copyOf(summary.candidateIndices()) : Set.of();
            for (int i = 0; i < sweep.points().size(); i++) if (!unassociated.contains(i)) unknownOrBound.add(i);
            run.radar.record(new ReviewInput.RawRadarSample(sweep, unknownOrBound,
                    summary == null || summary.truncated() || summary.downsampled(), false));
        }
    }

    private static void observeGallery(ReviewInput input, List<Evidence> history, Settings settings, RunState run,
                                       long deadline, ReviewRecord record) throws InterruptedException {
        var a = input.anomaly();
        var crop = new KeyframeCropTool();
        var observed = new HashSet<String>();
        for (int i = history.size() - 1; i >= 0; i--) {
            var e = history.get(i);
            var t = e.track();
            if (!Objects.equals(t.scenarioId(), a.scenarioId()) || !Objects.equals(t.runId(), a.runId())
                    || t.targetId() == null || t.missedFrames() != 0 || e.bbox() == null || e.frameRef() == null
                    || settings.cfg().liveIdentityTracking && !Objects.equals(t.lastVisionUs(), t.eventTimeUs())
                    || !observed.add(t.targetId())) continue;
            String confirmed = t.canonicalEntityId();
            if (confirmed == null && Objects.equals(t.targetId(), a.targetId())) confirmed = a.canonicalEntityId();
            String owner = confirmed == null ? "provisional:" + t.targetId() : confirmed;
            long version = confirmed == null ? 0 : t.entityVersion();
            synchronized (run) {
                var assignment = run.galleryOwners.get(t.targetId());
                if (assignment != null && !assignment.value.equals(owner)) continue;
                if (confirmed == null) run.provisional.putIfAbsent(t.targetId(), owner);
                else {
                    var provisional = run.provisional.remove(t.targetId());
                    if (provisional != null) {
                        var frames = run.gallery.shortlist(a.scenarioId(), a.runId(), provisional,
                                settings.cfg().imageGalleryMaxEntries).frames();
                        long confirmedVersion = Math.max(version, run.gallery.shortlist(a.scenarioId(), a.runId(), owner, 0).entityVersion());
                        for (var frame : frames) run.gallery.record(a.scenarioId(), a.runId(), owner, confirmedVersion, frame);
                    }
                }
            }
            if (!settings.visualConfigured() || System.nanoTime() >= deadline
                    || stateIs(a, t, "OCCLUDED", "SUPPRESSED") || t.trackPhase() == EntityIdentity.TrackPhase.SUPPRESSED) continue;
            var key = List.<Object>of(owner, version, e.frameRef(), e.bbox(), t.targetId());
            synchronized (run) {
                if (run.checkedCrops.containsKey(key)) continue;
                run.checkedCrops.put(key, new Timed<>(true, wallUs()));
            }
            // Capture quality from the crop service. A detector score is not a sharpness measurement.
            var scoped = new TrackState(t.scenarioId(), t.runId(), t.targetId(), t.eventTimeUs(), t.centerX(), t.centerY(),
                    t.width(), t.height(), t.velocityX(), t.velocityY(), t.rangeM(), t.radialVelocityMps(), t.age(),
                    t.missedFrames(), t.clipId(), t.canonicalTrackId(), t.revision(), t.radarSweepTimeUs(), owner, version,
                    t.trackPhase(), t.modalityState(), t.rangeUncertaintyM(), t.lastVisionUs(), t.lastRadarUs());
            boolean recorded = false;
            try {
                recorded = crop.recordKeyframe(settings.visual(), new Evidence(scoped, e.cluster(), e.frameRef(),
                        e.frameIndex(), e.bbox(), e.radarStatus(), e.activeRedAlert()), run.gallery, true, null, deadline);
            } finally {
                if (!recorded) synchronized (run) { run.checkedCrops.remove(key); }
            }
        }
    }

    private static RunState run(Settings settings, String scenario, String run) {
        return RUNS.computeIfAbsent(new RunKey(settings.namespace(), scenario, run),
                ignored -> new RunState(settings, scenario, run));
    }

    private static long wallUs() { return System.currentTimeMillis() * 1000; }

    static boolean terminal(String status) {
        return status != null && Set.of("applied", "duplicate", "expired", "rejected", "rolled_back")
                .contains(status.toLowerCase(Locale.ROOT));
    }

    private static void closePending(RunState run, String reviewId, String revisionId) {
        run.pendingReceipts.removeIf(key -> {
            if (!key.get(0).equals(reviewId) || revisionId != null && !key.get(1).equals(revisionId)) return false;
            PENDING_DEPTH.decrement();
            return true;
        });
    }

    private static boolean recordReceipt(RunState run, Settings settings, String reviewId, RevisionReceipt receipt, long now) {
        String status = receipt.status().toLowerCase(Locale.ROOT);
        synchronized (run) {
            run.prune(settings, now);
            var previous = run.states.get(reviewId);
            if (previous != null && terminal(previous.value())) return false;
            String revision = Objects.toString(receipt.revisionId(), Objects.toString(receipt.commandId(), reviewId));
            var key = List.of(revision);
            if (run.seenReceipts.putIfAbsent(key, new Timed<>(true, now)) != null) return false;
            RECEIPTS.computeIfAbsent(status, ignored -> new LongAdder()).increment();
            run.states.put(reviewId, new Timed<>(status, now));
            closePending(run, reviewId, receipt.revisionId());
            if (!Set.of("applied", "rolled_back").contains(status)) return true;
            try {
                if ("applied".equals(status)) applyGalleryReceipt(run, settings, receipt, revision, now);
                else rollbackGalleryReceipt(run, receipt, now);
            } catch (IllegalArgumentException staleOrInconsistent) {
                LOG.warn("Gallery receipt {} could not be reconciled: {}", revision, staleOrInconsistent.getMessage());
            }
            return true;
        }
    }

    private static void applyGalleryReceipt(RunState run, Settings settings, RevisionReceipt receipt, String revision, long now) {
        var issued = run.issued.get(revision);
        var command = issued == null ? null : issued.value();
        var payload = command == null ? JSON.createObjectNode() : command.payload();
        String reason = Objects.toString(receipt.reason(), "");
        String operation = command == null ? reason.startsWith("merged_into:") ? MERGE_ENTITY
                : reason.startsWith("split_into:") ? SPLIT_ENTITY : "" : command.operation();
        if (MERGE_ENTITY.equals(operation)) {
            String survivor = payload.path("survivorEntityId").asText(reason.startsWith("merged_into:") ? reason.substring(12) : null);
            String source = payload.path("sourceEntityId").asText(otherEntity(receipt, survivor));
            if (survivor == null || source == null || survivor.equals(source)) return;
            long version = Math.max(receipt.afterVersions().getOrDefault(survivor, -1L),
                    receipt.afterVersions().getOrDefault(source, -1L));
            if (version < 0) return;
            var members = new TreeSet<String>();
            run.gallery.shortlist(receipt.scenarioId(), receipt.runId(), source, settings.cfg().imageGalleryMaxEntries)
                    .frames().forEach(f -> members.add(f.trackletId()));
            if (command != null && payload.path("members").isArray() && command.targetId() != null) members.add(command.targetId());
            run.gallery.merge(survivor, source, version);
            run.galleryEdits.put(revision, new Timed<>(new GalleryEdit(operation, survivor, source, Set.copyOf(members)), now));
            members.forEach(id -> run.galleryOwners.put(id, new Timed<>(survivor, now)));
        } else if (SPLIT_ENTITY.equals(operation)) {
            String branch = reason.startsWith("split_into:") ? reason.substring(11) : payload.path("branchEntityId").asText(null);
            String original = payload.path("originalEntityId").asText(otherEntity(receipt, branch));
            if (branch == null || original == null || branch.equals(original)) return;
            var members = new TreeSet<String>();
            payload.path("members").forEach(node -> { if (node.isTextual()) members.add(node.asText()); });
            if (members.isEmpty() && receipt.scope() != null) members.addAll(receipt.scope().trackletIds());
            Long originalVersion = receipt.afterVersions().get(original), branchVersion = receipt.afterVersions().get(branch);
            if (members.isEmpty() || originalVersion == null || branchVersion == null) return;
            run.gallery.split(original, branch, members, originalVersion, branchVersion);
            run.galleryEdits.put(revision, new Timed<>(new GalleryEdit(operation, original, branch, Set.copyOf(members)), now));
            members.forEach(id -> run.galleryOwners.put(id, new Timed<>(branch, now)));
        }
    }

    private static String otherEntity(RevisionReceipt receipt, String entity) {
        var others = receipt.afterVersions().keySet().stream().filter(id -> !id.equals(entity)).toList();
        return others.size() == 1 ? others.get(0) : null;
    }

    private static void rollbackGalleryReceipt(RunState run, RevisionReceipt receipt, long now) {
        var entry = run.galleryEdits.get(receipt.rollbackOf());
        if (entry == null) return;
        var edit = entry.value();
        Long primaryVersion = receipt.afterVersions().get(edit.primary());
        Long secondaryVersion = receipt.afterVersions().get(edit.secondary());
        if (primaryVersion == null || secondaryVersion == null) return;
        if (MERGE_ENTITY.equals(edit.operation())) {
            run.gallery.split(edit.primary(), edit.secondary(), edit.members(), primaryVersion, secondaryVersion);
            edit.members().forEach(id -> run.galleryOwners.put(id, new Timed<>(edit.secondary(), now)));
        } else {
            run.gallery.merge(edit.primary(), edit.secondary(), Math.max(primaryVersion, secondaryVersion));
            edit.members().forEach(id -> run.galleryOwners.put(id, new Timed<>(edit.primary(), now)));
        }
    }

    static Answer blocked(Answer answer, String reason) {
        var row = (ObjectNode) answer.review().deepCopy();
        row.put("decision", "PENDING").put("reason", reason).put("rationale", reason)
                .put("pending_fallback", true);
        row.remove(List.of("operation", "canonical_track_id", "expected_version", "candidate_track_id"));
        return new Answer(answer.attemptId(), answer.scenarioId(), answer.runId(), null, row);
    }

    private static void initialize(ReviewInput input, FusionConfig cfg, ReviewRecord record) {
        var a = input.anomaly();
        record.windowEndUs = Objects.requireNonNullElse(a.windowEndUs(), a.eventTimeUs());
        record.windowStartUs = Objects.requireNonNullElse(a.windowStartUs(), record.windowEndUs - cfg.anomalyWindowUs);
        record.windowId = reviewWindow(input, cfg);
        record.canonicalEntityId = a.canonicalEntityId();
        if (record.canonicalEntityId == null) {
            record.canonicalEntityId = scopedHistory(input, a.eventTimeUs()).stream().map(Evidence::track)
                    .filter(t -> t.canonicalEntityId() != null).reduce((x, y) -> y).map(TrackState::canonicalEntityId).orElse(null);
        }
        record.quadrant = a.type().name();
        record.expiresAtUs = input.expiresAtUs();
        record.expectedEntityVersions.putAll(input.expectedEntityVersions());
        for (var e : snapshot(record, new TrajectoryRadarTool(), input, a.eventTimeUs())) {
            var t = e.track();
            if (t.canonicalEntityId() != null) {
                if (!input.expectedEntityVersions().containsKey(t.canonicalEntityId())) {
                    record.expectedEntityVersions.merge(t.canonicalEntityId(), t.entityVersion(), Math::max);
                }
            }
            record.observationUs.merge(t.targetId(), t.eventTimeUs(), Math::max);
        }
    }

    private static List<Evidence> scopedHistory(ReviewInput input, long asOfUs) {
        var a = input.anomaly();
        return new TrajectoryRadarTool().snapshot(input, asOfUs).stream()
                .filter(e -> Objects.equals(a.targetId(), e.track().targetId())
                        || a.canonicalEntityId() != null && a.canonicalEntityId().equals(e.track().canonicalEntityId()))
                .toList();
    }

    private static String windowRef(ReviewInput input, ReviewRecord record) {
        return "window:" + Objects.toString(input.anomaly().clipId(), "") + ":" + record.windowId;
    }

    private static ObjectNode radarEvidence(TrajectoryRadarTool.WindowHistory window) {
        var row = JSON.createObjectNode().put("windowId", window.windowId()).put("startUs", window.startUs())
                .put("endUs", window.endUs()).put("toolLatencyMs", window.toolLatencyMs());
        row.put("track_count", window.track().size());
        var tracks = row.putArray("recent_track");
        window.track().stream().skip(Math.max(0, window.track().size() - 6)).forEach(e -> {
            var track = e.track();
            var item = tracks.addObject().put("targetId", Objects.toString(track.targetId(), ""))
                    .put("frameIndex", e.frameIndex()).put("eventTimeUs", track.eventTimeUs())
                    .put("radarStatus", Objects.toString(e.radarStatus(), ""))
                    .put("missedFrames", track.missedFrames());
            if (track.canonicalEntityId() != null) item.put("canonicalEntityId", track.canonicalEntityId());
            if (e.cluster() != null) item.put("rangeM", e.cluster().rangeM());
        });
        row.put("associated_radar_count", window.associatedRadar().size());
        var associated = row.putArray("associatedRadar");
        window.associatedRadar().stream().skip(Math.max(0, window.associatedRadar().size() - 6)).forEach(r -> {
            var item = associated.addObject().put("sweepTimeUs", r.sweepTimeUs()).put("rangeM", r.rangeM())
                    .put("pointCount", r.pointCount());
            if (r.radialVelocityMps() != null) item.put("dopplerMps", r.radialVelocityMps());
            item.putNull("compVelocityMps");
        });
        row.set("evidenceRefs", JSON.valueToTree(window.evidenceRefs()));
        var raw = window.rawRadar();
        row.put("rawRadar_count", raw.sweeps().size());
        var sweeps = row.putArray("rawRadar");
        raw.sweeps().stream().skip(Math.max(0, raw.sweeps().size() - 8)).forEach(sweep -> {
            var item = sweeps.addObject().put("eventTimeUs", sweep.eventTimeUs()).put("clipId", Objects.toString(sweep.clipId(), ""))
                    .put("status", sweep.status().name()).put("truncated", sweep.truncated())
                    .put("unassociated_count", sweep.unassociatedCandidates().size());
            var candidates = item.putArray("unassociatedCandidates");
            sweep.unassociatedCandidates().stream().sorted(Comparator.comparingDouble(RawRadarHistory.CandidatePoint::quality).reversed())
                    .limit(4).forEach(c -> {
                        var candidate = candidates.addObject().put("eventTimeUs", c.eventTimeUs()).put("rangeM", c.rangeM())
                                .put("bearingDeg", c.bearingDeg()).put("radialVelocityMps", c.radialVelocityMps()).put("quality", c.quality());
                        candidate.set("ref", JSON.valueToTree(c.ref()));
                    });
        });
        row.set("unassociatedRadarSummary", JSON.valueToTree(raw.candidateSummaries()));
        return row;
    }

    private record Plan(String op, String candidate, double confidence, double minimum, ObjectNode payload,
                        List<String> entities, List<String> tracklets, List<String> refs) {}

    private static Answer consultWindow(ReviewInput input, Settings settings, ReviewResources resources, ReviewRecord record,
                                        RunState run, long deadline) throws Exception {
        var a = input.anomaly();
        var cfg = settings.cfg();
        var trajectory = new TrajectoryRadarTool();
        var window = measure(record, TRAJECTORY_TOOL, () -> trajectory.inspect(input, run.radar, cfg));
        record.evidence.set("window", radarEvidence(window));
        var history = snapshot(record, trajectory, input, record.windowEndUs);
        var target = window.track().stream().filter(e -> Objects.equals(e.track().targetId(), a.targetId())).toList();
        if (target.isEmpty()) target = history.stream().filter(e -> Objects.equals(e.track().targetId(), a.targetId())).toList();
        var latest = target.isEmpty() ? null : target.get(target.size() - 1);
        var query = trajectory.trajectory(history, a.targetId(), record.windowEndUs).lastObserved();
        var candidates = new TreeMap<String, Evidence>();
        var ids = new TreeSet<>(input.candidateVersions().keySet());
        if (a.candidateTrackId() != null) ids.add(a.candidateTrackId());
        String entity = record.canonicalEntityId;
        if (entity != null) history.stream().filter(e -> entity.equals(e.track().canonicalEntityId()))
                .map(e -> e.track().targetId()).forEach(ids::add);
        ids.removeIf(id -> Objects.equals(id, a.targetId()));
        long candidateCutoff = query == null ? record.windowEndUs : query.track().eventTimeUs() - 1;
        for (String id : ids) {
            var prior = trajectory.trajectory(history, id, candidateCutoff).lastObserved();
            if (prior != null) candidates.put(id, prior);
        }
        var motion = new MotionProjectionTool();
        var ranking = measure(record, MOTION_TOOL, () -> motion.rank(record.windowId, 0, query,
                List.copyOf(candidates.values()), cfg));
        record.evidence.set("motion_ranking", JSON.valueToTree(ranking));
        var gallery = measure(record, CROP_TOOL, () -> {
            observeGallery(input, history, settings, run, deadline, record);
            var owners = candidates.values().stream().map(e -> galleryOwner(e.track())).distinct().toList();
            return new KeyframeCropTool().compare(settings.visualConfigured() ? settings.visual() : null,
                    galleryInput(input, record), run.gallery, owners, Math.min(3, cfg.imageGalleryMaxEntries), deadline);
        });
        record.evidence.set("gallery", JSON.valueToTree(gallery));
        if (System.nanoTime() >= deadline) return pending(input, "slow_timeout", record);
        if (a.targetId() == null || latest == null) return pending(input, "window_target_missing", record);
        if (entity == null || a.expectedVersion() == null || !record.expectedEntityVersions.containsKey(entity))
            return pending(input, latest.track().trackletIdentity() == null ? "unversioned_window_target" : "tracklet_pending_binding", record);
        var refs = new LinkedHashSet<String>();
        refs.add(windowRef(input, record));
        refs.add(trackRef(latest));
        var plan = planWindow(input, record, cfg, window, history, target, query, candidates, ranking, gallery, refs);
        if (plan == null) return pending(input, "window_requires_corroboration", record);
        if (!(plan.confidence() >= plan.minimum())) return pending(input, "low_confidence", record);
        var proposal = new StructuredReviewModelClient.Proposal(plan.op(), plan.candidate(), plan.minimum(), plan.refs());
        var request = new StructuredReviewModelClient.Request(a.type(), record.windowId,
                record.expectedEntityVersions, record.evidence, proposal);
        var decision = evaluate(request, plan, settings, resources, record, deadline);
        if (!plan.op().equals(decision.decision()) || decision.confidence() < plan.minimum()) {
            return pending(input, decision.reason(), record);
        }
        var command = revision(input, a.targetId(), a.expectedVersion(), plan.op(), null, null, plan.candidate(),
                Math.min(plan.confidence(), decision.confidence()), record, cfg, plan.payload(), plan.entities(),
                plan.tracklets(), decision.citedEvidence());
        return answer(input, a.targetId(), command, decision.reason(), record);
    }

    @FunctionalInterface
    private interface ToolWork<T> { T run() throws Exception; }

    private static <T> T measure(ReviewRecord record, String name, ToolWork<T> work) throws Exception {
        long started = System.nanoTime();
        record.tools.add(name);
        try {
            return work.run();
        } finally {
            record.addToolLatency(name, started);
        }
    }

    private static String galleryOwner(TrackState track) {
        return Objects.toString(track.canonicalEntityId(), "provisional:" + track.targetId());
    }

    private static ReviewInput galleryInput(ReviewInput input, ReviewRecord record) {
        var a = input.anomaly();
        String owner = a.targetId() == null ? null : Objects.toString(record.canonicalEntityId, "provisional:" + a.targetId());
        var scoped = new AnomalyEvent(a.scenarioId(), a.runId(), a.targetId(), a.eventTimeUs(), a.type(), a.detail(),
                a.clipId(), a.radarSweepTimeUs(), a.candidateTrackId(), a.expectedVersion(), a.candidateVersion(),
                a.radarSweep(), record.windowId, record.windowStartUs, record.windowEndUs, a.evidenceSummary(),
                a.unassociatedRadarSummary(), owner, a.policyVersion());
        return new ReviewInput(input.reviewId(), input.attemptId(), scoped, input.expiresAtUs(), input.candidateVersions(),
                input.history(), input.rawRadar(), input.expectedEntityVersions());
    }

    private static String trackRef(Evidence e) {
        return "track:" + e.track().targetId() + "@" + e.track().eventTimeUs();
    }

    private static StructuredReviewModelClient.Decision evaluate(StructuredReviewModelClient.Request request, Plan plan,
            Settings settings, ReviewResources resources, ReviewRecord record, long deadline) throws Exception {
        if (!settings.llm()) {
            var local = JSON.createObjectNode().put("decision", plan.op()).put("candidate_track_id", plan.candidate())
                    .put("confidence", plan.confidence()).put("reason", "verified_local_evidence");
            local.set("cited_evidence", JSON.valueToTree(plan.refs()));
            return StructuredReviewModelClient.parse(local.toString(), request);
        }
        if (!settings.llmUrl().isBlank()) {
            long started = System.nanoTime();
            var result = new StructuredReviewModelClient().review(settings.llmUrl(), request, deadline);
            record.evidence.putObject("structured_model").put("latency_ms", (System.nanoTime() - started) / 1_000_000.0)
                    .put("decision", result.decision()).put("reason", result.reason());
            return result;
        }
        record.llm = ModelRouter.review(resources.models(), true, request, deadline);
        var advice = record.llm.advice();
        return advice == null ? StructuredReviewModelClient.pending(Objects.toString(record.llm.error(), "llm_unavailable"))
                : new StructuredReviewModelClient.Decision(advice.decision(), advice.candidate(), advice.evidenceRefs(),
                        advice.confidence(), advice.reason());
    }

    private static Plan planWindow(ReviewInput input, ReviewRecord record, FusionConfig cfg,
            TrajectoryRadarTool.WindowHistory window, List<Evidence> history, List<Evidence> target, Evidence query,
            Map<String, Evidence> candidates, MotionProjectionTool.Ranking ranking, KeyframeCropTool.GalleryComparison gallery,
            LinkedHashSet<String> refs) {
        var a = input.anomaly();
        String id = a.targetId(), entity = record.canonicalEntityId;
        var current = target.get(target.size() - 1).track();
        var summary = a.evidenceSummary();
        long end = record.windowEndUs;
        if (a.type() == AnomalyEvent.Type.NEITHER_SUPPORTED) return blindPlan(record, cfg, target, window, refs, id, entity);

        boolean persistentFalse = stateIs(a, current, "PERSISTENT_FALSE_DETECTION", "PERSISTENT_FALSE_TRACK",
                "persistent_false_detection", "persistent_false_track");
        long duration = Math.max(0, end - target.get(0).track().eventTimeUs());
        if (current.trackPhase() == EntityIdentity.TrackPhase.TENTATIVE && persistentFalse
                && target.stream().map(e -> e.track().eventTimeUs()).distinct().count() >= cfg.admissionMinObservations
                && duration >= cfg.admissionMinDurationUs && window.associatedRadar().isEmpty()
                && !gallery.hasUsableVisualEvidence() && (summary == null || summary.radarSweepCount() == 0)) {
            target.forEach(e -> refs.add(trackRef(e)));
            return new Plan(REJECT_FALSE_TRACK, null, .95, cfg.rejectRevisionMinConfidence,
                    JSON.createObjectNode().put("trackletId", id).put("reason", "persistent_false_detection"),
                    List.of(entity), List.of(id), List.copyOf(refs));
        }

        var best = ranking.first();
        boolean conflict = stateIs(a, current, "CROSS_MODAL_CONFLICT")
                || summary != null && "PRESENT_CONFLICT".equals(summary.radarStatus());
        if (best != null && ranking.topMargin() >= cfg.relinkMinVisualMargin) {
            var prior = candidates.get(best.candidateId());
            String other = prior.track().canonicalEntityId();
            if (entity.equals(other) && conflict) {
                var split = splitPlan(cfg, target, window, history, best, prior, refs, entity, id);
                if (split != null) return split;
            } else if (other != null && record.expectedEntityVersions.containsKey(other)) {
                Double visual = gallery.scores().get(other);
                double runnerUp = gallery.scores().entrySet().stream().filter(e -> !other.equals(e.getKey()))
                        .mapToDouble(Map.Entry::getValue).max().orElse(0);
                if (gallery.hasUsableVisualEvidence() && visual != null && visual >= cfg.relinkMinVisualSim
                        && visual - runnerUp >= cfg.relinkMinVisualMargin && query != null) {
                    double confidence = joint(cfg, best.check(), visual);
                    if (confidence >= cfg.relinkMinJointScore) {
                        refs.addAll(best.evidenceRefs());
                        refs.add(trackRef(query));
                        gallery.queryGallery().frames().forEach(frame -> refs.add(frame.frameRef()));
                        var candidateGallery = gallery.candidateGalleries().get(other);
                        if (candidateGallery != null) candidateGallery.frames().forEach(frame -> refs.add(frame.frameRef()));
                        record.evidence.put("candidate_entity_id", other).put("minimum_visual_score", cfg.relinkMinVisualSim)
                                .put("minimum_motion_margin", cfg.relinkMinVisualMargin);
                        double visualMargin = visual - runnerUp;
                        var payload = JSON.createObjectNode().put("survivorEntityId", other).put("sourceEntityId", entity)
                                .put("relinkVisualScore", visual).put("relinkVisualMargin", visualMargin)
                                .put("relinkPhysicsFeasible", best.check().feasible())
                                .put("relinkPhysicsScore", best.check().physicsScore())
                                .put("relinkPhysicsGapUs", best.check().dtUs());
                        var hypothesis = input.evidenceBundle() == null ? null : input.evidenceBundle().hypothesis();
                        if (hypothesis != null) payload.put("hypothesisId", hypothesis.id())
                                .put("generation", hypothesis.generation())
                                .put("candidateGraphEpoch", hypothesis.candidateGraphEpoch())
                                .put("validUntil", hypothesis.validUntilUs());
                        payload.putArray("members").add(id).add(best.candidateId());
                        return new Plan(MERGE_ENTITY, best.candidateId(), confidence, cfg.mergeRevisionMinConfidence,
                                payload, List.of(other, entity), List.of(id, best.candidateId()), List.copyOf(refs));
                    }
                }
            }
        }
        // An unresolved identity hypothesis cannot be used to infer which sensor is wrong.
        if (!candidates.isEmpty() || summary == null) return null;
        boolean radarFailed = Set.of("MISSING", "NO_RETURN", "PRESENT_CONFLICT", "REJECTED").contains(
                Objects.toString(summary.radarStatus(), ""));
        boolean visionFailed = Set.of("MISSING", "REJECTED", "OCCLUDED", "FAILED", "PRESENT_CONFLICT").contains(
                Objects.toString(summary.visionStatus(), ""));
        String modality = null;
        int support = 0;
        if (radarFailed && "PASSED".equals(summary.visionStatus()) && summary.visionObservationCount() >= 2) {
            modality = "RADAR";
            support = summary.visionObservationCount();
        } else if (visionFailed && summary.radarSweepCount() >= 2 && window.associatedRadar().size() >= 2) {
            modality = "VISION";
            support = summary.radarSweepCount();
        }
        if (modality == null) return null;
        refs.add("gates:" + record.windowId + ":" + summary.visionStatus() + ":" + summary.radarStatus());
        var payload = JSON.createObjectNode().put("entityId", entity).put("modality", modality)
                .put("trustScore", Math.max(0, cfg.modalityTrustFloor * .5)).put("fromUs", end)
                .put("untilUs", end + cfg.anomalyWindowUs);
        return new Plan(SET_MODALITY_TRUST, null, Math.min(.95, .75 + .025 * support), cfg.trustRevisionMinConfidence,
                payload, List.of(entity), List.of(id), List.copyOf(refs));
    }

    private static Plan splitPlan(FusionConfig cfg, List<Evidence> target, TrajectoryRadarTool.WindowHistory window,
            List<Evidence> history, MotionProjectionTool.CandidateResult best, Evidence prior, LinkedHashSet<String> refs,
            String entity, String id) {
        var pair = target.stream().filter(e -> e.cluster() != null && "valid".equals(e.radarStatus()))
                .flatMap(e -> history.stream().filter(other -> best.candidateId().equals(other.track().targetId())
                        && entity.equals(other.track().canonicalEntityId()) && other.cluster() != null
                        && "valid".equals(other.radarStatus()) && e.cluster().radarSweepTimeUs() == other.cluster().radarSweepTimeUs()
                        && e.cluster().radarSweepTimeUs() >= window.startUs()
                        && Math.abs(e.cluster().rangeM() - other.cluster().rangeM()) > 2 * cfg.radarRangeErrorM)
                        .map(other -> List.of(e, other)))
                .findFirst().orElse(null);
        if (pair == null) return null;
        var branch = pair.get(0);
        var branchPrior = target.stream().filter(e -> e.track().eventTimeUs() < branch.track().eventTimeUs()
                && e.track().missedFrames() == 0 && e.bbox() != null).reduce((x, y) -> y).orElse(null);
        var branchMotion = new MotionProjectionTool().check(branch, branchPrior, cfg);
        if (!branchMotion.feasible()) return null;
        refs.add(trackRef(branchPrior));
        refs.add(trackRef(prior));
        for (var e : pair) refs.add("radar:" + e.track().clipId() + ":" + e.cluster().radarSweepTimeUs()
                + ":" + e.cluster().pointIndices());
        var payload = JSON.createObjectNode().put("originalEntityId", entity);
        payload.putArray("members").add(id);
        double confidence = Math.min(.98, Math.min(best.check().physicsScore(), branchMotion.physicsScore()));
        return new Plan(SPLIT_ENTITY, best.candidateId(), confidence, cfg.splitRevisionMinConfidence, payload,
                List.of(entity), List.of(id, best.candidateId()), List.copyOf(refs));
    }

    private static Plan blindPlan(ReviewRecord record, FusionConfig cfg, List<Evidence> target,
            TrajectoryRadarTool.WindowHistory window, LinkedHashSet<String> refs, String id, String entity) {
        var anchor = target.stream().filter(e -> e.cluster() != null && "valid".equals(e.radarStatus())
                && positive(e.cluster().rangeM())).reduce((x, y) -> y).orElse(null);
        if (anchor == null) return null;
        double range = anchor.cluster().rangeM();
        Double velocity = anchor.cluster().compVelocityMps() != null ? anchor.cluster().compVelocityMps() : anchor.cluster().dopplerMps();
        if (velocity == null || !Double.isFinite(velocity)) return null;
        long measuredUs = anchor.cluster().radarSweepTimeUs();
        long start = Math.max(measuredUs, window.startUs());
        long end = window.endUs() + cfg.dualCoastMaxUs;
        double dt = Math.max(0, end - measuredUs) / 1_000_000.0;
        double displacement = velocity * dt;
        double error = cfg.radarRangeErrorM + cfg.radialSpeedErrorMps * dt + .5 * cfg.maxRadialAccelerationMps2 * dt * dt;
        double low = Math.max(0, range + Math.min(0, displacement) - error);
        double high = range + Math.max(0, displacement) + error;
        if (!Double.isFinite(high) || end <= start) return null;
        var payload = JSON.createObjectNode().put("entityId", entity).put("startUs", start).put("endUs", end)
                .put("rangeLowM", low).put("rangeHighM", high).put("degradationLevel",
                        error > cfg.maxRangeUncertaintyM || window.endUs() - measuredUs > cfg.dualCoastMaxUs
                                ? "BLIND_DEGRADED" : "DUAL_COAST_REACHABLE");
        refs.add("radar:" + anchor.track().clipId() + ":" + measuredUs + ":" + anchor.cluster().pointIndices());
        return new Plan(BLIND_ZONE_ASSESS, null, .9, cfg.blindRevisionMinConfidence, payload,
                List.of(entity), List.of(id), List.copyOf(refs));
    }

    private record Settings(FusionConfig cfg, String visual, boolean llm, String llmUrl, String namespace,
                            boolean visualConfigured, long cooldownUs, int concurrency) {}

    private static Settings settings(RunnerContext ctx) throws Exception {

        var config = ctx.getConfig();

        String token = config.getStr(SESSION, "");

        var session = token.isBlank() ? null : NavigationPipelineJob.session(token);
        var cfg = session == null ? FusionConfig.fromJson(config.getStr(DISTRIBUTED_CONFIG, "{}")).validate() : session.config;
        String visual = session == null ? config.getStr(DISTRIBUTED_VISUAL_URL, "http://127.0.0.1:18185") : session.visualUrl;
        return new Settings(cfg, visual, config.getBool(DISTRIBUTED_LLM_CONFIGURED, true),
                session == null ? config.getStr(DISTRIBUTED_LLM_URL, "") : Objects.toString(session.llmUrl, ""),
                token.isBlank() ? "distributed" : token,
                config.getBool(DISTRIBUTED_VLM_CONFIGURED, true) && visual != null && !visual.isBlank(),
                Math.max(0, Long.parseLong(config.getStr("navigation.review.cooldown-us", Long.toString(cfg.anomalyWindowUs)))),
                Math.max(1, Integer.parseInt(config.getStr("navigation.review.per-entity-concurrency", "1"))));
    }



    private static void runReview(Event event, RunnerContext ctx, String action) throws Exception {

        runReview((String) event.getAttr("body"), ctx, action);
    }

    private static void runReview(String body, RunnerContext ctx, String action) throws Exception {
        var input = JSON.readValue(body, ReviewInput.class);
        var settings = settings(ctx);
        if (!"distributed".equals(settings.namespace())) {
            var session = NavigationPipelineJob.session(settings.namespace());
            var admitted = session.admittedInput(input);
            if (admitted == null) return;
            if (admitted.evidenceBundle() != null
                    && admitted.anomaly().type() != AnomalyEvent.Type.OCCLUSION_RELINK) {
                session.scheduleShadow(admitted);
                return;
            }
            if (!ctx.getConfig().getBool(HISTORICAL_REPLAY, false)
                    && admitted.anomaly().type() != AnomalyEvent.Type.OCCLUSION_RELINK) {
                session.schedule(admitted, deadline -> fallback(admitted, "missing_evidence_bundle"));
                return;
            }
            final ReviewResources resources;
            try {
                resources = reviewResources(settings, ctx, admitted.anomaly().type(), true);
            } catch (Exception ex) {
                session.schedule(admitted, deadline -> fallback(admitted, "evidence_unavailable:" + ex.getClass().getSimpleName()));
                return;
            }
            session.schedule(admitted, deadline -> {
                TIMING_SESSION.set(session);
                try {
                    return evaluateReview(admitted, settings, resources, action, deadline, true);
                } finally {
                    TIMING_SESSION.remove();
                }
            });
            return;
        }
        if (!ctx.getConfig().getBool(HISTORICAL_REPLAY, false)) {
            if (input.anomaly().type() == AnomalyEvent.Type.OCCLUSION_RELINK
                    && input.evidenceBundle() != null) {
                long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(settings.cfg().slowTimeoutMs);
                emit(ctx, ctx.getSensoryMemory(), evaluateReview(input, settings,
                        reviewResources(settings, ctx, input.anomaly().type(), true), action, deadline, false));
                return;
            }
            emit(ctx, ctx.getSensoryMemory(), fallback(input, "missing_async_evidence_adapter"));
            return;
        }
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(settings.cfg().slowTimeoutMs);
        emit(ctx, ctx.getSensoryMemory(), evaluateReview(input, settings,
                reviewResources(settings, ctx, input.anomaly().type(), false), action, deadline, false));
    }

    private record ReviewResources(RunnerContext context, ModelRouter.ModelLookup models, Map<String, Tool> tools) {}

    static Answer evaluateDistributedRelink(ReviewInput input, FusionConfig cfg, String visual, boolean vlm,
                                            long deadline) {
        var settings = new Settings(cfg, visual, false, "", "distributed", vlm, cfg.anomalyWindowUs, 1);
        return evaluateReview(input, settings, new ReviewResources(null, name -> null, Map.of()),
                "onOcclusionRelink", deadline, false);
    }

    private static ReviewResources reviewResources(Settings settings, RunnerContext ctx, AnomalyEvent.Type type,
                                                   boolean detached) throws Exception {
        var tools = new LinkedHashMap<String, Tool>();
        if (settings.llm() && !modalityWindow(type)) {
            var names = type == AnomalyEvent.Type.OCCLUSION_RELINK
                    ? List.of(TRAJECTORY_TOOL, MOTION_TOOL, CROP_TOOL) : List.of(TRAJECTORY_TOOL, MOTION_TOOL);
            for (String name : names) tools.put(name, (Tool) ctx.getResource(name, ResourceType.TOOL));
        }
        if (!detached) return new ReviewResources(ctx, name -> (BaseChatModelSetup) ctx.getResource(name, ResourceType.CHAT_MODEL), tools);
        var models = new HashMap<String, BaseChatModelSetup>();
        if (settings.llm() && (!modalityWindow(type) || settings.llmUrl().isBlank())) {
            for (String name : List.of("reviewChatModel7b", "reviewChatModel14b")) {
                models.put(name, (BaseChatModelSetup) ctx.getResource(name, ResourceType.CHAT_MODEL));
            }
        }
        return new ReviewResources(null, models::get, tools);
    }

    private static Answer evaluateReview(ReviewInput input, Settings settings, ReviewResources resources, String action,
                                         long deadline, boolean locallyAdmitted) {
        var a = input.anomaly();
        var record = new ReviewRecord(action);
        long started = System.nanoTime();
        Answer result;
        RunState run = null;
        String subject = null;
        boolean admitted = false;
        boolean quadrant = modalityWindow(a.type());
        try {
            run = run(settings, a.scenarioId(), a.runId());
            initialize(input, settings.cfg(), record);
            feedRadar(input, run);
            var history = snapshot(record, new TrajectoryRadarTool(), input, a.eventTimeUs());
            subject = Objects.toString(record.canonicalEntityId,
                    Objects.toString(a.targetId(), "clip:" + a.clipId()));
            String blocked = quadrant && !locallyAdmitted ? admit(input, settings, record, run, subject,
                    risk(input, scopedHistory(input, a.eventTimeUs()), settings.cfg())) : null;
            if (blocked != null) {
                // The radar stream and new crop observations are still ingested for a coalesced event.
                observeGallery(input, history, settings, run, deadline, record);
                result = pending(input, blocked, record);
            } else {
                admitted = true;
                ACTIVE.increment();
                ADMITTED.increment();
                if (!quadrant) observeGallery(input, history, settings, run, deadline, record);
                result = quadrant ? consultWindow(input, settings, resources, record, run, deadline)
                        : consult(input, settings, resources, deadline, record, run);
                if (System.nanoTime() >= deadline) result = pending(input, "slow_timeout", record);
            }
        } catch (Exception ex) {

            if (ex instanceof InterruptedException) Thread.currentThread().interrupt();

            String reason = Thread.currentThread().isInterrupted() ? "slow_interrupted"

                    : ex instanceof HttpTimeoutException ? "slow_timeout" : "evidence_unavailable:" + ex.getClass().getSimpleName();

            Throwable root = ex;

            while (root.getCause() != null && root.getCause() != root) root = root.getCause();

            String message = Objects.toString(ex.getMessage(), "").replaceAll("\\s+", " ");

            String location = ex instanceof JsonMappingException mapping && !mapping.getPath().isEmpty()

                    ? mapping.getPathReference() : Arrays.stream(root.getStackTrace()).findFirst().map(Object::toString).orElse("");

            record.evidence.putObject("error").put("type", ex.getClass().getSimpleName())

                    .put("message", message.substring(0, Math.min(message.length(), 400)))

                    .put("root_type", root.getClass().getSimpleName()).put("location", location);

            LOG.warn("Review {} attempt {} failed ({})", action, input.attemptId(), reason, ex);

            result = quadrant || "slow_timeout".equals(reason) ? pending(input, reason, record)
                    : answer(input, a.targetId(), null, reason, record);
        } finally {
            if (admitted) {
                ACTIVE.decrement();
                if (quadrant && !locallyAdmitted) synchronized (run) {
                    run.active.computeIfPresent(subject, (key, count) -> count > 1 ? count - 1 : null);
                }
            }
        }

        ((ObjectNode) result.review()).put("review_elapsed_us", (System.nanoTime() - started) / 1000);
        if (!locallyAdmitted && run != null && result.command() != null) synchronized (run) {
            var command = result.command();
            var state = run.states.get(input.reviewId());
            if (state != null && terminal(state.value())) result = blocked(result, "review_expired_or_applied");
            else {
                long now = wallUs();
                var first = run.issued.get(command.revisionId());
                if (first != null) {
                    command = first.value();
                    result = new Answer(result.attemptId(), result.scenarioId(), result.runId(), command, result.review());
                    ((ObjectNode) result.review()).put("expires_at_us", command.expiresAtUs());
                } else run.issued.put(command.revisionId(), new Timed<>(command, now));
                run.states.put(input.reviewId(), new Timed<>("awaiting_receipt", now));
                if (run.pendingReceipts.add(List.of(input.reviewId(), command.revisionId()))) PENDING_DEPTH.increment();
                COMMANDS.computeIfAbsent(command.operation(), ignored -> new LongAdder()).increment();
            }
        }
        if (result.review().path("pending_fallback").asBoolean()) PENDING_FALLBACKS.increment();
        if ("slow_timeout".equals(result.review().path("reason").asText())) TIMEOUTS.increment();
        return result;

    }



    private static void emit(RunnerContext ctx, org.apache.flink.agents.api.context.MemoryObject sensory, Answer result)

            throws Exception {


        ctx.sendEvent(new OutputEvent(JSON.writeValueAsString(result)));

    }



    private static Answer consult(ReviewInput input, Settings settings, ReviewResources resources, long deadline,

                                  ReviewRecord record, RunState run) throws Exception {

        var a = input.anomaly();

        boolean relink = a.type() == AnomalyEvent.Type.OCCLUSION_RELINK;

        var ids = new TreeSet<>(input.candidateVersions().keySet());

        String contextJson = JSON.writeValueAsString(new ToolContext(input, settings.cfg(), settings.visual(),
                deadline, settings.visualConfigured()));

        if (resources.context() != null) resources.context().getSensoryMemory().set(REVIEW_CONTEXT, contextJson);

        var invocation = INVOCATION.get();

        INVOCATION.set(new Invocation(contextJson, record, run));

        try {

            var summary = JSON.createObjectNode().put("anomaly_type", a.type().name()).put("clip_id", a.clipId())

                    .put("target_id", a.targetId()).put("event_time_us", a.eventTimeUs());

            summary.set("candidate_track_ids", JSON.valueToTree(ids));

            if (relink) {
                MotionProjectionTool("", contextJson);
                if (record.feasible.isEmpty()) return answer(input, a.targetId(), null, "no_physical_candidate", record);
                KeyframeCropTool("", "compare all physically feasible candidates", contextJson);
                if (System.nanoTime() >= deadline) return pending(input, "slow_timeout", record);
                ids.retainAll(record.feasible.keySet());
                summary.set("candidate_track_ids", JSON.valueToTree(ids));
                summary.set("verified_physics", record.evidence.path("physics"));
                summary.set("visual_evidence", record.evidence.path("visual"));
            }

            summary.put("review_hint", switch (a.type()) {

                case OCCLUSION_RELINK -> "Use the verified motion and visual evidence to decide. Use TrajectoryRadarTool if track details are needed.";

                case MISSING_EVIDENCE -> "Use TrajectoryRadarTool to confirm persistent radar loss with an active red alert. NOTE only if confirmed.";

                case LATE_RADAR -> "Use MotionProjectionTool to find a unique close radar cluster. NOTE only if found.";
                default -> "Review the available evidence and abstain unless a supported action is established.";

            });

            if (relink && !settings.llm()) {
                var bundle = input.evidenceBundle();
                var localAdvice = bundle != null && bundle.hypothesis() != null
                        ? authoritativeRelink(settings.cfg(), record, bundle)
                        : localRelinkAdvice(settings.cfg(), record.visualScores, record.physics, candidateRoots(record, bundle));
                if (localAdvice == null || !record.verifiedVisualCandidates.contains(localAdvice.candidate())
                        && !radarReview(record,bundle,localAdvice.candidate())) {
                    record.evidence.putObject("local_authority")
                            .put("decision", "ABSTAIN").put("reason", "local_relink_evidence_below_threshold");
                    return answer(input, a.targetId(), null, "local_relink_evidence_below_threshold", record);
                }
                record.evidence.putObject("local_authority").put("decision", "RELINK")
                        .put("candidate_track_id", localAdvice.candidate()).put("confidence", localAdvice.confidence())
                        .put("reason", localAdvice.reason());
                record.llm = new ModelRouter.Result(localAdvice, List.of(), null);
            } else {
                record.llm = ModelRouter.review(resources.context(), resources.models(), settings.llm(), summary, ids, relink, deadline,
                        resources.tools(), contextJson, record);
            }

        } finally {

            if (invocation == null) INVOCATION.remove();

            else INVOCATION.set(invocation);

        }

        var advice = record.llm.advice();

        String target = a.targetId();

        if (advice == null) return answer(input, target, null, "llm_unavailable", record);

        RevisionCommand cmd = null;

        if (relink && "RELINK".equals(advice.decision())) {

            String id = advice.candidate();

            var prior = record.feasible.get(id);

            var physics = record.physics.get(id);

            Double visual = record.visualScores.get(id);

            var roots = candidateRoots(record, input.evidenceBundle());
            double runnerUp = record.visualScores.entrySet().stream().filter(entry ->
                            !roots.getOrDefault(id, id).equals(roots.getOrDefault(entry.getKey(), entry.getKey())))
                    .mapToDouble(Map.Entry::getValue).max().orElse(0);

            if (a.expectedVersion() == null || prior == null || physics == null || !physics.feasible() || visual == null
                    || !record.verifiedVisualCandidates.contains(id) && !radarReview(record,input.evidenceBundle(),id)) {

                return answer(input, target, null, "unverified_relink_blocked", record);

            }

            var cfg = settings.cfg();

            var bundle = input.evidenceBundle();
            boolean authority = bundle != null && bundle.hypothesis() != null;
            var jointDecision = authority ? relinkDecision(cfg, record, bundle) : null;
            if (authority ? jointDecision == null || !id.equals(jointDecision.candidate())
                    : visual < cfg.relinkMinVisualSim || visual - runnerUp < cfg.relinkMinVisualMargin
                      || joint(cfg, physics, visual) < cfg.relinkMinJointScore) {

                return answer(input, target, null, "score_below_threshold", record);

            }

            var current = input.history().stream().map(evidence -> evidence.track())
                    .filter(track -> a.targetId().equals(track.targetId()) && track.eventTimeUs() <= a.eventTimeUs())
                    .max(Comparator.comparingLong(TrackState::eventTimeUs)).orElse(null);
            if (input.submissionBinding() != null) current = input.submissionBinding();
            var topology = input.evidenceBundle() == null ? null : input.evidenceBundle().advisoryTopology().get(id);
            String survivor = topology == null ? prior.track().canonicalEntityId() : topology.canonicalId();
            if (survivor != null && current != null && current.trackletIdentity() != null) {
                if (current.canonicalEntityId() == null)
                    return pending(input, "tracklet_pending_binding", record);
                String source = current.canonicalEntityId();
                if (source.equals(survivor)) return answer(input, target, null, "already_linked", record);
                record.expectedEntityVersions.put(survivor,
                        topology == null ? prior.track().entityVersion() : topology.entityVersion());
                record.expectedEntityVersions.put(source, current.entityVersion());
                double visualMargin = authority ? jointDecision.margin() : visual - runnerUp;
                var payload = JSON.createObjectNode().put("survivorEntityId", survivor).put("sourceEntityId", source)
                        .put("relinkVisualScore", visual).put("relinkVisualMargin", visualMargin)
                        .put("relinkPhysicsFeasible", physics.feasible())
                        .put("relinkPhysicsScore", physics.physicsScore())
                        .put("relinkPhysicsGapUs", authority ? jointDecision.gapUs() : physics.dtUs());
                if (authority) {
                    payload.put("relinkJointMargin", true).put("relinkStableUnique", jointDecision.stableUnique());
                    if (id.equals(record.evidence.at("/visual/supported_pair").asText()))
                        payload.set("relinkModelPair", record.evidence.at("/visual/model_comparison").deepCopy());
                    if (jointDecision.radar()) payload.put("relinkRadarVerified",true);
                    var consensus = record.multiFrameMatches.get(id);
                    if (consensus != null) payload.put("relinkUsablePairs", consensus.usablePairs())
                            .put("relinkSpread", consensus.spread());
                    payload.set("relinkReviewedCandidates", JSON.valueToTree(bundle.hypothesis().candidates()));
                }
                var hypothesis = input.evidenceBundle() == null ? null : input.evidenceBundle().hypothesis();
                if (hypothesis != null) payload.put("hypothesisId", hypothesis.id())
                        .put("generation", hypothesis.generation())
                        .put("candidateGraphEpoch", hypothesis.candidateGraphEpoch())
                        .put("validUntil", hypothesis.validUntilUs());
                cmd = revision(input, target, a.expectedVersion(), MERGE_ENTITY, null, null, id,
                        advice.confidence(), record, cfg, payload, List.of(survivor, source), List.of(),
                        List.of(windowRef(input, record), trackRef(prior)));
            } else {
                cmd = command(input, target, a.expectedVersion(), "RELINK_TRACK", prior.track().canonicalTrackId(),
                        input.candidateVersions().get(id), id, advice.confidence(), record, cfg);
            }

        } else if ("NOTE".equals(advice.decision())) {

            if (a.type() == AnomalyEvent.Type.MISSING_EVIDENCE && record.confirmedLoss) {

                cmd = command(input, target, a.expectedVersion(), "ALERT_NOTE_MISSING", null, null, null, advice.confidence(), record, settings.cfg());

            } else if (a.type() == AnomalyEvent.Type.LATE_RADAR && record.lateMatch != null) {

                var track = record.lateMatch.evidence().track();

                target = track.targetId();

                cmd = command(input, target, track.revision(), "SUPPLEMENT_LATE_EVIDENCE", null, null, null, advice.confidence(), record, settings.cfg());

            }

        }

        if (relink && cmd == null) {
            var cfg = settings.cfg();
            boolean passes = record.visualScores.entrySet().stream().anyMatch(row -> {
                var motion = record.physics.get(row.getKey());
                return motion != null && motion.feasible() && row.getValue() >= cfg.relinkMinVisualSim
                        && joint(cfg, motion, row.getValue()) >= cfg.relinkMinJointScore;
            });
            return answer(input, target, null, record.visualScores.isEmpty() ? "visual_evidence_unavailable"
                    : passes ? "model_abstained_despite_passing_scores" : "score_below_threshold", record);
        }
        return answer(input, target, cmd, cmd != null && relink ? "verified_relink" : advice.reason(), record);

    }



    static Answer timeout(ReviewInput input) {
        TIMEOUTS.increment();
        PENDING_FALLBACKS.increment();
        return fallback(input, "slow_timeout");
    }

    static Answer fallback(ReviewInput input, String reason) {
        String action = switch (input.anomaly().type()) {
            case OCCLUSION_RELINK -> "onOcclusionRelink";
            case MISSING_EVIDENCE -> "onMissingEvidence";
            case LATE_RADAR -> "onLateRadar";
            case BOTH_SUPPORTED, VISION_ONLY, RADAR_ONLY, NEITHER_SUPPORTED -> "onModalityWindow";
            default -> "onLegacyAnomaly";
        };
        return pending(input, reason, new ReviewRecord(action));
    }


    private static Answer answer(ReviewInput input, String target, RevisionCommand command, String reason, ReviewRecord record) {

        var a = input.anomaly();

        var review = JSON.createObjectNode().put("review_id", input.reviewId()).put("attempt_id", input.attemptId())

                .put("scenario_id", a.scenarioId()).put("run_id", a.runId()).put("clip_id", a.clipId())

                .put("target_id", target).put("type", a.type().name()).put("event_time_us", a.eventTimeUs())

                .put("expires_at_us", input.expiresAtUs()).put("reason", reason).put("rationale", reason)

                .put("decision", command == null ? (record.pendingFallback ? "PENDING" : "ABSTAIN")
                        : switch (command.operation()) {
                            case "RELINK_TRACK" -> "RELINK";
                            case "ALERT_NOTE_MISSING", "SUPPLEMENT_LATE_EVIDENCE" -> "NOTE";
                            default -> command.operation();
                        });

        if (command != null) review.put("operation", command.operation()).put("canonical_track_id", command.canonicalTrackId())

                .put("expected_version", command.expectedVersion()).put("candidate_track_id", command.candidateTrackId());

        review.put("executionStatus", command == null ? "NO_COMMAND" : "PROPOSED");
        if (command == null) review.put("abstainReason", reason);
        input.history().stream().map(evidence -> evidence.track())
                .filter(track -> Objects.equals(target, track.targetId()) && track.trackletIdentity() != null)
                .max(Comparator.comparingLong(TrackState::eventTimeUs)).ifPresent(track ->
                        review.set("trackletIdentity", JSON.valueToTree(track.trackletIdentity())));
        if (command != null && command.targetInvariant() != null)
            review.set("targetInvariant", JSON.valueToTree(command.targetInvariant()));
        record.writeTo(review);
        var visual = record.evidence.path("visual");
        if (visual.has("identity_check")) {
            int calls = 0;
            boolean used = false;
            for (var row : visual.path("model_comparisons")) {
                if (row.has("elapsed_us")) calls++;
                if (row.at("/result/confidence").isNumber()) used = true;
            }
            if (visual.path("history_comparison").has("elapsed_us")) calls++;
            review.put("vlm_invoked", calls > 0).put("vlm_used", used)
                    .put("vlm_requests", calls).put("vlm_reason", visual.path("identity_check").asText());
            if (calls > 0) review.put("vlm_model", Phase2ReviewService.VLM);
        }

        return new Answer(input.attemptId(), a.scenarioId(), a.runId(), command, review);

    }



    private static RevisionCommand command(ReviewInput input, String target, long version, String operation,
                                           String canonical, Long canonicalVersion, String candidate,
                                           double confidence, ReviewRecord record, FusionConfig cfg) {
        var payload = JSON.createObjectNode().put("targetId", target);
        if (canonical != null) payload.put("canonicalTrackId", canonical);
        if (candidate != null) payload.put("candidateTrackId", candidate);
        var ids = record.canonicalEntityId == null ? List.<String>of() : List.of(record.canonicalEntityId);
        return revision(input, target, version, operation, canonical, canonicalVersion, candidate, confidence,
                record, cfg, payload, ids, List.of(target), List.of(windowRef(input, record)));
    }

    private static RevisionCommand revision(ReviewInput input, String target, long version, String operation,
                                            String canonical, Long canonicalVersion, String candidate, double confidence,
                                            ReviewRecord record, FusionConfig cfg, ObjectNode payload,
                                            List<String> entities, List<String> tracklets, List<String> refs) {
        var a = input.anomaly();
        String policy = Objects.toString(a.policyVersion(), cfg.policyVersion);
        var revisionKey = new ArrayList<>(Arrays.asList(a.scenarioId(), a.runId(), a.clipId(), target,
                record.windowId, a.type().name(), operation, canonical, candidate, policy));
        if (MERGE_ENTITY.equals(operation) && a.type() == AnomalyEvent.Type.OCCLUSION_RELINK) {
            revisionKey.add(payload.path("hypothesisId").asText());
            revisionKey.add(payload.path("generation").asText());
            revisionKey.add(payload.path("candidateGraphEpoch").asText());
            revisionKey.add(Long.toString(a.eventTimeUs()));
        }
        String source = JSON.valueToTree(revisionKey).toString();
        String revisionId = "review-" + UUID.nameUUIDFromBytes(source.getBytes(StandardCharsets.UTF_8));
        record.revisionId = revisionId;
        long scopeEnd = switch (operation) {
            case SET_MODALITY_TRUST -> payload.path("untilUs").asLong();
            case BLIND_ZONE_ASSESS -> payload.path("endUs").asLong();
            default -> record.windowEndUs;
        };
        var scope = new RevisionScope(tracklets.isEmpty() ? "ENTITY" : "TRACKLET", entities, tracklets,
                record.windowStartUs, scopeEnd);
        var versions = new TreeMap<String, Long>();
        for (String id : entities) {
            var expected = record.expectedEntityVersions.get(id);
            if (expected != null) versions.put(id, expected);
        }
        String audit = "fa_reviews.jsonl#" + input.attemptId();
        var evidence = new LinkedHashSet<>(refs);
        evidence.add(audit);
        var command = new RevisionCommand(a.scenarioId(), a.runId(), target, version, a.eventTimeUs(), operation, audit,
                a.clipId(), input.reviewId(), canonical, canonicalVersion, candidate, a, revisionId, scope,
                a.eventTimeUs(), record.expiresAtUs, confidence, versions, payload, List.copyOf(evidence), policy, null);
        var required = new TreeSet<>(tracklets);
        required.add(target);
        if (candidate != null && !entities.contains(candidate)) required.add(candidate);
        var samples = new TreeMap<String, TrackState>();
        for (var sample : input.history()) {
            var track = sample.track();
            if (required.contains(track.targetId()) && track.trackletIdentity() != null && track.eventTimeUs() <= a.eventTimeUs())
                samples.merge(track.targetId(), track, (old, next) -> old.eventTimeUs() <= next.eventTimeUs() ? next : old);
        }
        var binding = input.submissionBinding();
        if (binding != null && target.equals(binding.targetId()) && binding.trackletIdentity() != null)
            samples.put(target, binding);
        if (!samples.keySet().containsAll(required) || !versions.keySet().containsAll(entities)) return command;
        var reads = new TreeMap<String, Long>();
        var writes = new TreeMap<String, Long>();
        versions.forEach((key, value) -> reads.put("entity:" + key, value));
        versions.forEach((key, value) -> writes.put("entity:" + key, value));
        var bindings = samples.values().stream().map(track -> {
            var fragment = track.trackletIdentity();
            reads.put("tracklet:" + fragment.trackletId(), fragment.trackletVersion());
            var member = MERGE_ENTITY.equals(operation) && a.type() == AnomalyEvent.Type.OCCLUSION_RELINK
                    && input.evidenceBundle() != null && Objects.equals(candidate, track.targetId())
                    ? input.evidenceBundle().advisoryTopology().get(track.targetId()) : null;
            return new TargetInvariant.Binding(track.targetId(), fragment.trackletId(), fragment.trackletVersion(),
                    member == null ? track.canonicalEntityId() : member.canonicalId(), track.trackPhase());
        }).toList();
        return command.withTargetInvariant(new TargetInvariant(bindings, record.windowStartUs, scopeEnd,
                TargetInvariant.digest(evidence), reads, writes));
    }

    private static Answer pending(ReviewInput input, String reason, ReviewRecord record) {
        record.pendingFallback = true;
        return answer(input, input.anomaly().targetId(), null, reason, record);
    }

    static boolean modalityWindow(AnomalyEvent.Type type) {
        return switch (type) {
            case BOTH_SUPPORTED, VISION_ONLY, RADAR_ONLY, NEITHER_SUPPORTED -> true;
            default -> false;
        };
    }
}
