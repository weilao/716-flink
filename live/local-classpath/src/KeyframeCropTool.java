package cn.ship716.nav.agent;



import cn.ship716.nav.fusion.EvidenceRingBuffer.Evidence;
import cn.ship716.nav.fusion.ReviewInput;
import cn.ship716.nav.fusion.EvidenceBundle;

import com.fasterxml.jackson.databind.JsonNode;

import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;

import java.net.URI;

import java.net.http.*;

import java.time.Duration;

import java.util.*;



/** Calls /compare with recorded bounding boxes; never contacts the detector. */

public final class KeyframeCropTool {

    private static final ObjectMapper JSON = new ObjectMapper();

    static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(Duration.ofMillis(2000))

            .version(HttpClient.Version.HTTP_1_1).build();

    public record Comparison(Map<String, Double> scores, String top1Id, double margin, long elapsedUs,

                             Map<String, JsonNode> details) {}



    public record GalleryComparison(String status, String windowId, long galleryVersion,
                                    VisualGallery.Shortlist queryGallery,
                                    Map<String, VisualGallery.Shortlist> candidateGalleries,
                                    Map<String, Double> scores, boolean hasUsableVisualEvidence,
                                    double toolLatencyMs) {}

    /** The caller supplies occlusion and view metadata from its observation pipeline. */
    public boolean recordKeyframe(String url, Evidence evidence, VisualGallery gallery, boolean unoccluded,
                                  Double viewAngleDeg, long deadlineNs) throws InterruptedException {
        if (!unoccluded || evidence == null || evidence.bbox() == null || evidence.frameRef() == null
                || evidence.track().missedFrames() != 0 || evidence.track().canonicalEntityId() == null) return false;
        var state = evidence.track();
        gallery.requireScope(state.scenarioId(), state.runId());
        try {
            var body = JSON.writeValueAsString(roi(state.targetId(), evidence));
            var response = JSON.readTree(post(endpoint(url, "/quality"), body, null, deadlineNs, () -> {}));
            if (!"ok".equals(response.path("status").asText())) return false;
            var frame = new VisualGallery.Frame(state.targetId(), state.clipId(), evidence.frameRef(), state.eventTimeUs(),
                    evidence.bbox(), response.path("sharpness").asDouble(Double.NaN),
                    response.path("feature_quality").asDouble(Double.NaN), true,
                    response.path("crop_area_px").asDouble(Double.NaN), viewAngleDeg);
            gallery.record(state.scenarioId(), state.runId(), state.canonicalEntityId(), state.entityVersion(), frame);
            return gallery.shortlist(state.scenarioId(), state.runId(), state.canonicalEntityId(), Integer.MAX_VALUE,
                    state.eventTimeUs(), state.eventTimeUs()).frames().contains(frame);
        } catch (IOException | IllegalArgumentException failure) {
            return false;
        } catch (InterruptedException interrupted) {
            throw interrupted;
        } catch (Exception failure) {
            return false;
        }
    }

    public GalleryComparison compare(String url, ReviewInput input, VisualGallery gallery,
                                     Collection<String> candidateEntityIds, int topK, long deadlineNs)
            throws InterruptedException {
        long start = System.nanoTime();
        var a = input.anomaly();
        gallery.requireScope(a.scenarioId(), a.runId());
        long cutoff = a.windowEndUs() == null ? a.eventTimeUs() : a.windowEndUs();
        var query = a.canonicalEntityId() == null ? null : gallery.shortlist(a.scenarioId(), a.runId(),
                a.canonicalEntityId(), topK, a.windowStartUs() == null ? cutoff : a.windowStartUs(), cutoff);
        var lists = new LinkedHashMap<String, VisualGallery.Shortlist>();
        candidateEntityIds.stream().filter(Objects::nonNull).filter(id -> !id.equals(a.canonicalEntityId())).distinct()
                .sorted().forEach(id -> lists.put(id, gallery.shortlist(a.scenarioId(), a.runId(), id,
                        topK, Long.MIN_VALUE, cutoff)));
        var scores = new LinkedHashMap<String, Double>();
        if (query != null && query.hasUsableVisualEvidence()) {
            var specs = new LinkedHashMap<String, Map<String, Object>>();
            var owners = new HashMap<String, String>();
            for (int level = 0; level < topK && specs.size() < 32; level++) {
                int sizeBefore = specs.size();
                for (var entry : lists.entrySet()) {
                    if (specs.size() == 32) break;
                    if (entry.getValue().frames().size() <= level) continue;
                    String cropId = "crop_" + specs.size();
                    specs.put(cropId, roi(cropId, entry.getValue().frames().get(level)));
                    owners.put(cropId, entry.getKey());
                }
                if (specs.size() == sizeBefore) break;
            }
            if (!specs.isEmpty()) {
                try {
                    var comparison = compareRois(url, a.runId(), roi("query", query.frames().get(0)), specs,
                            deadlineNs, () -> {});
                    var values = new TreeMap<String, List<Double>>();
                    comparison.scores().forEach((id, value) -> values.computeIfAbsent(owners.get(id), ignored -> new ArrayList<>()).add(value));
                    values.forEach((id, matches) -> scores.put(id, median(matches)));
                } catch (InterruptedException interrupted) {
                    throw interrupted;
                } catch (Exception unavailable) {
                    scores.clear();
                }
            }
        }
        boolean usable = !scores.isEmpty();
        return new GalleryComparison(usable ? "ok" : "insufficient_visual_evidence", a.windowId(),
                query == null ? -1 : query.galleryVersion(), query, Map.copyOf(lists), Map.copyOf(scores), usable,
                (System.nanoTime() - start) / 1_000_000.0);
    }

    public record Pair(String id, EvidenceBundle.CropRef query, EvidenceBundle.CropRef candidate) {}
    public record Match(String candidate, int usablePairs, Double median, Double spread, String verdict) {}
    public record PreparedVisual(List<Match> matches, List<String> pairEvidence, Pair representative,
                                 String status, Map<String,Pair> byCandidate) {
        public PreparedVisual {
            matches = List.copyOf(matches);
            pairEvidence = List.copyOf(pairEvidence);
            byCandidate = Map.copyOf(byCandidate);
        }
        public PreparedVisual(List<Match> matches, List<String> evidence, Pair pair, String status) {
            this(matches, evidence, pair, status, Map.of());
        }
    }

    public PreparedVisual prepare(String url, EvidenceBundle bundle, long deadlineNs) throws Exception {
        var compatible = bundle.physics().stream().filter(EvidenceBundle.Physics::compatible)
                .map(EvidenceBundle.Physics::candidate).toList();
        return prepare(url, bundle, compatible, deadlineNs);
    }

    PreparedVisual prepare(String url, EvidenceBundle bundle, Collection<String> compatible, long deadlineNs) throws Exception {
        return prepare(url, bundle, compatible, deadlineNs, null);
    }

    PreparedVisual prepare(String url, EvidenceBundle bundle, Collection<String> compatible, long deadlineNs,
                           Long afterMissUs) throws Exception {
        var refs = new TreeMap<String, List<EvidenceBundle.CropRef>>();
        bundle.crops().forEach(crop -> refs.computeIfAbsent(crop.targetId(), ignored -> new ArrayList<>()).add(crop));
        var query = refs.getOrDefault(bundle.targetId(), List.of());
        boolean partialAlignment = compatible.size() == 1 && bundle.hypothesis() != null
                && !bundle.hypothesis().competing();
        var pairs = new LinkedHashMap<String, Pair>();
        // Reserve one fresh query per owner before filling the service's 24-pair budget.
        if (afterMissUs != null) {
            var fresh = query.stream().filter(q -> q.eventTimeUs() > afterMissUs)
                    .max(Comparator.comparingLong(EvidenceBundle.CropRef::eventTimeUs)).orElse(null);
            if (fresh != null) for (var owner : compatible) {
                var history = refs.getOrDefault(owner, List.of());
                if (!history.isEmpty() && pairs.size() < 24) {
                    String id = "fresh/" + pairs.size();
                    pairs.put(id, new Pair(id, fresh, history.get(0)));
                }
            }
        }
        for (int i = 0; i < 6 && pairs.size() < 24; i++) {
            for (String candidate : compatible) {
                var candidates = refs.getOrDefault(candidate, List.of());
                int qi = i < 4 ? i : i - 4;
                int ci = i < 4 ? i : 1 - qi;
                if (ci >= candidates.size() || qi >= query.size() || pairs.size() == 24) continue;
                if (pairs.values().stream().anyMatch(p -> p.query().equals(query.get(qi))
                        && p.candidate().equals(candidates.get(ci)))) continue;
                String id = "pair/" + pairs.size();
                pairs.put(id, new Pair(id, query.get(qi), candidates.get(ci)));
            }
        }
        if (afterMissUs != null) {
            for (var q : query.stream().filter(c -> c.eventTimeUs() > afterMissUs).limit(3).toList())
                for (int i = 0; i < 3; i++) for (var owner : compatible) {
                    var history = refs.getOrDefault(owner, List.of());
                    if (i >= history.size() || pairs.size() >= 24) continue;
                    var c = history.get(i);
                    if (pairs.values().stream().anyMatch(p -> p.query().equals(q) && p.candidate().equals(c))) continue;
                    String id = "fresh/" + pairs.size();
                    pairs.put(id, new Pair(id, q, c));
                }
        }
        if (pairs.isEmpty()) return new PreparedVisual(List.of(), List.of(), null, "no_causal_frame_pair");
        var payload = pairs.values().stream().map(pair -> Map.of("pair_id", pair.id(),
                "query", cropSpec(pair.query()), "candidate", cropSpec(pair.candidate()))).toList();
        var response = JSON.readTree(post(endpoint(url, "/evidence/local"),
                JSON.writeValueAsString(Map.of("pairs", payload, "partial_alignment", partialAlignment)),
                null, deadlineNs));
        if (!"ok".equals(response.path("status").asText()) || !response.path("pairs").isArray())
            return new PreparedVisual(List.of(), List.of(), null, "local_unavailable");
        var observations = new TreeMap<String, JsonNode>();
        for (var observation : response.path("pairs")) {
            String id = observation.path("pair_id").asText();
            if (!pairs.containsKey(id) || observations.putIfAbsent(id, observation) != null)
                return new PreparedVisual(List.of(), List.of(), null, "invalid_local_response");
        }
        var fallback = new LinkedHashMap<String, Pair>();
        if (observations.values().stream().noneMatch(row -> row.path("usable").asBoolean())) {
            for (int i = 0; i < 5; i++) for (String candidate : compatible) {
                var options = refs.getOrDefault(candidate, List.of());
                addAlternatePair(fallback, query, i, options, i + 5);
                addAlternatePair(fallback, query, i + 5, options, i);
            }
        }
        if (!fallback.isEmpty()) {
            try {
                var alternatePayload = fallback.values().stream().map(pair -> Map.of("pair_id", pair.id(),
                        "query", cropSpec(pair.query()), "candidate", cropSpec(pair.candidate()))).toList();
                long limit = Math.min(deadlineNs, System.nanoTime() + Duration.ofMillis(750).toNanos());
                var extra = JSON.readTree(post(endpoint(url, "/evidence/local"),
                        JSON.writeValueAsString(Map.of("pairs", alternatePayload,
                                "partial_alignment", partialAlignment)), null, limit));
                if ("ok".equals(extra.path("status").asText()) && extra.path("pairs").isArray()) {
                    for (var row : extra.path("pairs")) {
                        String id = row.path("pair_id").asText();
                        if (fallback.containsKey(id) && observations.putIfAbsent(id, row) == null)
                            pairs.put(id, fallback.get(id));
                    }
                }
            } catch (IOException unavailable) {
                // Preserve the first comparison when alternate frames cannot be fetched.
            }
        }
        var scores = new TreeMap<String, List<Double>>();
        var quality = new ArrayList<String>();
        var usable = new ArrayList<Pair>();
        for (var pair : pairs.values()) {
            var row = observations.get(pair.id());
            if (row == null) continue;
            var audit = row.deepCopy();
            if (audit instanceof com.fasterxml.jackson.databind.node.ObjectNode fields)
                fields.put("query_frame", pair.query().id()).put("candidate_frame", pair.candidate().id())
                        .put("candidate_track_id", pair.candidate().targetId());
            quality.add(audit.toString());
            var score = row.path("local_similarity");
            if (!row.path("usable").asBoolean() || !validQuality(row.path("query_quality"))
                    || !validQuality(row.path("candidate_quality")) || !unitValue(score)) continue;
            usable.add(pair);
        }
        var aligned = usable.stream().filter(pair -> observations.get(pair.id()).path("edge_aligned").asBoolean()).toList();
        boolean confidentAlignment = aligned.stream().filter(pair ->
                        observations.get(pair.id()).path("local_similarity").asDouble() >= .83)
                .map(pair -> pair.query().id()).distinct().count() >= 3;
        if (query.size() >= 2 && compatible.stream().anyMatch(id -> refs.getOrDefault(id, List.of()).size() >= 2)
                && !confidentAlignment && (usable.size() < 2 || !aligned.isEmpty() || weakPairAgreement(usable, observations))) {
            var gallery = new ArrayList<Map<String, Object>>();
            var byId = new HashMap<String, EvidenceBundle.CropRef>();
            for (String owner : refs.keySet()) {
                if (!owner.equals(bundle.targetId()) && !compatible.contains(owner)) continue;
                for (var crop : refs.get(owner)) {
                    if (gallery.size() == 64) break;
                    var spec = cropSpec(crop);
                    spec.put("owner", owner);
                    spec.put("event_time_us", crop.eventTimeUs());
                    gallery.add(spec);
                    byId.put(crop.id(), crop);
                }
            }
            try {
                long limit = Math.min(deadlineNs, System.nanoTime() + Duration.ofMillis(1100).toNanos());
                var ranked = JSON.readTree(post(endpoint(url, "/evidence/gallery"),
                        JSON.writeValueAsString(Map.of("query_id", bundle.targetId(), "crops", gallery,
                                "partial_alignment", partialAlignment)), null, limit));
                if ("ok".equals(ranked.path("status").asText())) for (var row : ranked.path("pairs")) {
                    String pairId = row.path("pair_id").asText();
                    var q = byId.get(row.path("query_id").asText());
                    var c = byId.get(row.path("candidate_id").asText());
                    if (q == null || c == null || !q.targetId().equals(bundle.targetId())
                            || !compatible.contains(c.targetId()) || !row.path("usable").asBoolean()
                            || !validQuality(row.path("query_quality")) || !validQuality(row.path("candidate_quality"))
                            || !unitValue(row.path("local_similarity")) || observations.putIfAbsent(pairId, row) != null)
                        continue;
                    usable.add(new Pair(pairId, q, c));
                    quality.add(((com.fasterxml.jackson.databind.node.ObjectNode) row.deepCopy())
                            .put("query_frame", q.id()).put("candidate_frame", c.id())
                            .put("candidate_track_id", c.targetId()).toString());
                }
            } catch (IOException unavailable) {
                // Older servers still provide the bounded pair endpoint.
            }
        }
        usable.sort(Comparator.comparingDouble((Pair pair) -> pairQuality(observations.get(pair.id()))).reversed());
        var seenQuery = new TreeMap<String, Set<String>>();
        var seenCandidate = new TreeMap<String, Set<String>>();
        var usedAlignment = new HashSet<String>();
        for (var pair : usable) {
            var target = pair.candidate().targetId();
            var q = seenQuery.computeIfAbsent(target, id -> new HashSet<>());
            var c = seenCandidate.computeIfAbsent(target, id -> new HashSet<>());
            if (q.contains(pair.query().id()) || c.contains(pair.candidate().id()) || q.size() >= 5) continue;
            q.add(pair.query().id());
            c.add(pair.candidate().id());
            var score = observations.get(pair.id()).path("local_similarity");
            if (observations.get(pair.id()).path("edge_aligned").asBoolean()) usedAlignment.add(target);
            scores.computeIfAbsent(target, ignored -> new ArrayList<>()).add(score.asDouble());
        }
        var matches = new ArrayList<Match>();
        for (var entry : scores.entrySet()) {
            var values = entry.getValue();
            if (usedAlignment.contains(entry.getKey()) && values.size() < 3) continue;
            double mid = median(values), spread = Collections.max(values) - Collections.min(values);
            String verdict = values.size() >= 2 && spread <= .15 && mid >= .84 ? "support"
                    : values.size() >= 2 && spread <= .15 && mid <= .35 ? "contradict" : "unresolved";
            matches.add(new Match(entry.getKey(), values.size(), mid, spread, verdict));
        }
        var stable = matches.stream().sorted(Comparator.comparingDouble((Match m) -> m.median()).reversed()
                .thenComparing(Match::candidate)).toList();
        var eligible = afterMissUs == null ? usable : usable.stream()
                .filter(p -> p.query().eventTimeUs() > afterMissUs
                        && p.candidate().eventTimeUs() < p.query().eventTimeUs()).toList();
        var byCandidate = new TreeMap<String,Pair>();
        for (var owner : compatible) {
            Pair best = reviewPair(owner, eligible, observations);
            if (best != null) byCandidate.put(owner, best);
        }
        if (stable.isEmpty()) {
            String owner = pairs.values().iterator().next().candidate().targetId();
            return new PreparedVisual(matches, quality, reviewPair(owner, eligible, observations),
                    "quality_insufficient", byCandidate);
        }
        boolean hasCompetition = bundle.hypothesis().competing() || compatible.size() > 1;
        var top = stable.get(0);
        boolean differentiated = !hasCompetition || stable.size() == compatible.size()
                && stable.size() > 1 && top.median() - stable.get(1).median() >= .15
                && stable.stream().allMatch(m -> m.usablePairs() >= 2 && m.spread() <= .15);
        boolean unresolved = !("support".equals(top.verdict()) && differentiated)
                && !(matches.size() == compatible.size()
                && matches.stream().allMatch(m -> "contradict".equals(m.verdict())));
        // Only the representative of the selected candidate may change, never its local consensus.
        return new PreparedVisual(matches, quality, unresolved || afterMissUs != null
                ? reviewPair(top.candidate(), eligible, observations) : null,
                unresolved ? "local_unresolved" : "local_informative", byCandidate);
    }

    // Choose an already evaluated pair. Recombining two independently ranked images would bypass
    // the service's checks on relative scale, aspect and angle. Neither score uses local similarity.
    static Pair reviewPair(String owner, List<Pair> pairs, Map<String, JsonNode> rows) {
        Pair best = null;
        double bestScore = -1;
        for (Pair pair : pairs) {
            if (!owner.equals(pair.candidate().targetId())
                    || pair.candidate().eventTimeUs() >= pair.query().eventTimeUs()) continue;
            var row = rows.get(pair.id());
            if (row == null || !row.path("usable").asBoolean() || !unitValue(row.path("local_similarity"))) continue;
            double current = reviewQuality(pair.query(), row.path("query_quality"));
            double history = reviewQuality(pair.candidate(), row.path("candidate_quality"));
            double score = Math.min(current, history);
            if (score > bestScore) {
                bestScore = score;
                best = pair;
            }
        }
        return best;
    }

    private static double reviewQuality(EvidenceBundle.CropRef crop, JsonNode quality) {
        if (!validQuality(quality) || !unitValue(quality.path("feature_quality"))) return -1;
        double confidence = crop.box().confidence();
        if (!(confidence >= .30 && confidence <= 1)) return -1;
        // feature_quality includes measured sharpness, area, clipping, exposure and contrast.
        return quality.path("feature_quality").asDouble() * confidence;
    }

    private static double pairQuality(JsonNode row) {
        return Math.min(row.path("query_quality").path("feature_quality").asDouble(),
                row.path("candidate_quality").path("feature_quality").asDouble());
    }

    private static boolean weakPairAgreement(List<Pair> usable, Map<String, JsonNode> observations) {
        var byCandidate = new HashMap<String, List<Double>>();
        for (var pair : usable)
            byCandidate.computeIfAbsent(pair.candidate().targetId(), ignored -> new ArrayList<>())
                    .add(observations.get(pair.id()).path("local_similarity").asDouble());
        return byCandidate.values().stream().anyMatch(values ->
                Collections.max(values) - Collections.min(values) > .15);
    }

    private static void addAlternatePair(Map<String, Pair> pairs, List<EvidenceBundle.CropRef> query, int qi,
                                         List<EvidenceBundle.CropRef> candidate, int ci) {
        if (pairs.size() >= 12 || qi >= query.size() || ci >= candidate.size()) return;
        String id = "alternate/" + pairs.size();
        pairs.put(id, new Pair(id, query.get(qi), candidate.get(ci)));
    }

    public static Map<String, Object> cropSpec(EvidenceBundle.CropRef ref) {
        var spec = roi(ref.id(), ref.frameRef(), ref.box(), ref.clipId());
        spec.put("detection_confidence", ref.box().confidence());
        return spec;
    }

    JsonNode compareOnDemand(String url, Pair pair, long deadlineNs) throws Exception {
        return compareOnDemand(url, pair, deadlineNs, Map.of());
    }

    JsonNode compareOnDemand(String url, Pair pair, long deadlineNs, Map<String,Object> liveReview) throws Exception {
        long remaining = java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(deadlineNs - System.nanoTime());
        var payload = new LinkedHashMap<String,Object>(Map.of("query", cropSpec(pair.query()), "candidate", cropSpec(pair.candidate()),
                "model_version", Phase2ReviewService.VLM, "budget_ms", Math.max(1, remaining)));
        if (!liveReview.isEmpty()) payload.put("live_review", liveReview);
        var result = JSON.readTree(post(endpoint(url, "/evidence/vlm"), JSON.writeValueAsString(payload),
                null, deadlineNs));
        if (result instanceof com.fasterxml.jackson.databind.node.ObjectNode envelope)
            envelope.remove(List.of("backend", "inference_ms", "run_id"));
        return Phase2ReviewService.checkVerdict(result, pair);
    }

    private static boolean unitValue(JsonNode value) {
        return value.isNumber() && value.asDouble() >= 0 && value.asDouble() <= 1;
    }

    private static boolean validQuality(JsonNode q) {
        return q.path("usable").asBoolean() && q.path("quality_flags").isArray() && q.path("quality_flags").isEmpty()
                && q.path("effective_subject_area_px").asDouble(-1) >= (q.has("visible_width_px") ? 144 : 256)
                && unitValue(q.path("border_truncation")) && (q.path("border_truncation").asDouble() < .20
                || q.path("single_edge_usable").asBoolean() && q.path("edge_sides").asInt() == 1
                && unitValue(q.path("clipped_area_fraction")) && q.path("clipped_area_fraction").asDouble() <= .02)
                && (q.has("relative_edge_energy")
                ? q.path("contrast").asDouble(-1) >= .025
                    && q.path("sharpness").asDouble(-1) >= 2 && q.path("relative_edge_energy").asDouble(-1) >= 2.5
                    && q.path("normalized_sharpness").asDouble(-1) >= .035
                    && unitValue(q.path("dark_fraction")) && unitValue(q.path("bright_fraction"))
                    && q.path("dark_fraction").asDouble() + q.path("bright_fraction").asDouble() <= .65
                : q.path("contrast").asDouble(-1) >= .08 && q.path("sharpness").asDouble(-1) >= 18);
    }

    static double median(List<Double> values) {
        var sorted = values.stream().sorted().toList();
        int middle = sorted.size() / 2;
        return (sorted.size() & 1) == 1 ? sorted.get(middle) : (sorted.get(middle - 1) + sorted.get(middle)) / 2;
    }

    static final class CompareFailure extends IOException {

        final String reason;



        CompareFailure(String reason, String error) {

            super(error);

            this.reason = reason;

        }

    }



    public Comparison compare(String url, String run, Evidence query, Map<String, Evidence> candidates, long deadlineNs)

            throws Exception {

        return compare(url, run, query, candidates, deadlineNs, () -> {});

    }



    Comparison compare(String url, String run, Evidence query, Map<String, Evidence> candidates, long deadlineNs,

                       Runnable onAttempt) throws Exception {
        return compare(url, run, query, candidates, deadlineNs, onAttempt, false, List.of());
    }

    Comparison compare(String url, String run, Evidence query, Map<String, Evidence> candidates, long deadlineNs,
                       Runnable onAttempt, boolean localOnly, List<EvidenceBundle.CropRef> crops) throws Exception {
        var representatives = new HashMap<String, EvidenceBundle.CropRef>();
        crops.forEach(crop -> representatives.putIfAbsent(crop.targetId(), crop));
        var specs = new LinkedHashMap<String, Map<String, Object>>();
        candidates.forEach((id, evidence) -> specs.put(id, representativeRoi(id, evidence, representatives.get(id))));
        String queryId = query.track().targetId();
        return compareRois(url, run, representativeRoi(queryId, query, representatives.get(queryId)),
                specs, deadlineNs, onAttempt, localOnly);
    }

    private static Map<String, Object> representativeRoi(String id, Evidence fallback, EvidenceBundle.CropRef crop) {
        return crop == null ? roi(id, fallback) : roi(id, crop.frameRef(), crop.box(), crop.clipId());
    }

    private Comparison compareRois(String url, String run, Map<String, Object> query,
                                   Map<String, Map<String, Object>> candidates, long deadlineNs,
                                   Runnable onAttempt) throws Exception {
        return compareRois(url, run, query, candidates, deadlineNs, onAttempt, false);
    }

    private Comparison compareRois(String url, String run, Map<String, Object> query,
                                   Map<String, Map<String, Object>> candidates, long deadlineNs,
                                   Runnable onAttempt, boolean localOnly) throws Exception {
        long start = System.nanoTime();
        var body = JSON.writeValueAsString(Map.of("run_id", run, "query", query, "candidates", candidates.values(),
                "local_only", localOnly));
        var response = JSON.readTree(post(endpoint(url, "/compare"), body, null, deadlineNs, onAttempt));

        var scores = new LinkedHashMap<String, Double>();

        var details = new LinkedHashMap<String, JsonNode>();

        if (!"ok".equals(response.path("status").asText()) || !response.path("candidates").isArray()) {

            String reason = response.path("vlm_reason").asText();

            if ("timeout".equals(reason) || "VlmError".equals(reason)) {

                throw new CompareFailure(reason, response.path("vlm_error").asText(reason));

            }

            throw new IOException("Visual evidence unavailable");

        }

        for (var row : response.path("candidates")) {

            String id = row.path("track_id").asText();

            double score = row.path("visual_score").asDouble(Double.NaN);

            if (!candidates.containsKey(id) || !(score >= 0 && score <= 1) || scores.putIfAbsent(id, score) != null) {

                throw new IOException("Invalid visual evidence");

            }

            var detail = JSON.createObjectNode();

            for (var key : List.of("multicue_score", "vlm_used", "vlm_model", "vlm_score", "vlm_latency_ms", "vlm_reason", "vlm_error")) {

                if (row.has(key)) detail.set(key, row.get(key));

                else if ((key.equals("vlm_reason") || key.equals("vlm_error")) && response.has(key)) detail.set(key, response.get(key));

            }

            if (!detail.isEmpty()) details.put(id, detail);

        }

        if (scores.size() != candidates.size()) throw new IOException("Incomplete visual evidence");

        var rank = scores.keySet().stream().sorted(Comparator.<String>comparingDouble(scores::get).reversed()

                .thenComparing(Comparator.naturalOrder())).toList();

        String top = rank.get(0);

        double margin = scores.get(top) - (rank.size() == 1 ? 0 : scores.get(rank.get(1)));

        if (!top.equals(response.path("top1_id").asText())

                || !(Math.abs(margin - response.path("margin").asDouble(Double.NaN)) <= 1e-6)) {

            throw new IOException("Inconsistent visual ranking");

        }

        return new Comparison(Collections.unmodifiableMap(scores), top, margin, (System.nanoTime() - start) / 1000,

                Collections.unmodifiableMap(details));

    }



    static URI endpoint(String base, String suffix) {

        String url = base.replaceAll("/+$", "");

        return URI.create(url.endsWith(suffix) ? url : url + suffix);

    }



    static String post(URI uri, String body, String key, long deadlineNs) throws Exception {

        return post(uri, body, key, deadlineNs, () -> {});

    }



    private static String post(URI uri, String body, String key, long deadlineNs, Runnable onAttempt) throws Exception {

        long remaining = deadlineNs - System.nanoTime();

        if (remaining <= 0) throw new HttpTimeoutException("Slow-lane deadline");

        var request = HttpRequest.newBuilder(uri).timeout(Duration.ofNanos(Math.min(remaining, Duration.ofMillis(25000).toNanos())))

                .header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(body));

        DesktopReviewTrace.bind(request,uri);
        if (key != null && !key.isBlank()) request.header("Authorization", "Bearer " + key);

        onAttempt.run();

        var future = HTTP.sendAsync(request.build(), HttpResponse.BodyHandlers.ofString());

        try {

            var response = future.get(Math.max(1, deadlineNs - System.nanoTime()), java.util.concurrent.TimeUnit.NANOSECONDS);

            if (response.statusCode() != 200) throw new IOException("HTTP " + response.statusCode());

            return response.body();

        } catch (java.util.concurrent.TimeoutException e) {

            throw new HttpTimeoutException("Slow-lane deadline");

        } catch (java.util.concurrent.ExecutionException e) {

            if (e.getCause() instanceof Exception cause) throw cause;

            throw e;

        } finally {

            if (!future.isDone()) future.cancel(true);

        }

    }



    private static Map<String, Object> roi(String id, Evidence evidence) {
        return roi(id, evidence.frameRef(), evidence.bbox(), evidence.track().clipId());
    }

    private static Map<String, Object> roi(String id, VisualGallery.Frame frame) {
        return roi(id, frame.frameRef(), frame.bbox(), frame.clipId());
    }

    private static Map<String, Object> roi(String id, String ref, cn.ship716.nav.contract.DetectionBox box, String clip) {
        var spec = new LinkedHashMap<String, Object>();
        spec.put("track_id", id);
        spec.put("frame_ref", ref);
        spec.put("bbox", List.of(box.x1(), box.y1(), box.x2(), box.y2()));
        if (clip != null) spec.put("clip_id", clip);
        return spec;
    }
}
