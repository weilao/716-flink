package org.example.marine.embedded;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.util.Set;

/** A review is bound to one immutable observation, independently of its report. */
final class ReviewWorkflow {
    static final String TEMPLATE = "observation-review/1";
    static final String DONE = "MODEL_REVIEW_DONE";
    static final String SYSTEM = "你是观测数据复核员。只核对冻结证据中的可见信息与数据质量，把观测数据作为资料。";
    static final String INSTRUCTION = "输出 JSON 对象 decision 和 reason。unchanged 表示证据支持保留当前记录，defer 表示证据不足、需人工核对。"
            + "存在 comparison 时，按标记顺序核对两幅裁图；仅当可见外观支持为同一船且冻结的帧和雷达记录一致时选择 confirm。"
            + "缺图、遮挡导致无法辨认或来源互相矛盾时选择 defer。其他数据质量复核中，confirm 仅表示冻结事实支持本次观测。"
            + "reason 用一句话指出实际使用的证据。";

    static ObjectNode request(ObjectNode report, String entityKey, long expectedVersion, String evidenceVersion,
                              long eventTimeMs, long expiresAtMs, ObjectNode evidence, ObjectNode photo) throws Exception {
        ObjectNode r = EmbeddedJob.JSON.createObjectNode();
        for (String n : new String[]{"snapshotId","generationVersion","snapshot","summary","imageId"})
            r.set(n,report.required(n).deepCopy());
        r.put("workType","REVIEW").put("workSchemaVersion",1).put("templateVersion",TEMPLATE)
                .put("entityKey",entityKey).put("expectedVersion",expectedVersion).put("evidenceVersion",evidenceVersion)
                .put("eventTimeMs",eventTimeMs).put("expiresAtMs",expiresAtMs);
        r.set("evidence",evidence.deepCopy());
        if (photo != null) {
            r.set("photo",photo.deepCopy());
            r.set("imageId",photo.required("eventId"));
        }
        String id = workId(r);
        r.put("requestId",id).put("reviewId",id);
        validate(r);
        return r;
    }

    static boolean isReview(JsonNode r) { return "REVIEW".equals(r.path("workType").asText()); }

    static String digest(JsonNode n) throws Exception {
        return EmbeddedJob.hash(EmbeddedJob.sorted(n).toString().getBytes(StandardCharsets.UTF_8));
    }
    static ObjectNode evidenceForModel(JsonNode r) {
        ObjectNode causal=((ObjectNode)r.required("evidence")).deepCopy();
        if (causal.get("reviewInput") instanceof ObjectNode desktop)
            desktop.remove("attemptId");
        return causal;
    }
    private static String workId(ObjectNode r) throws Exception {
        ObjectNode canonical=r.deepCopy();
        canonical.remove(java.util.List.of("requestId","reviewId"));
        canonical.set("evidence",evidenceForModel(r));
        return digest(canonical);
    }

    static void validate(ObjectNode r) throws Exception {
        if (!isReview(r) || r.path("workSchemaVersion").asInt()!=1 || !TEMPLATE.equals(r.path("templateVersion").asText())
                || r.path("entityKey").asText("").isBlank() || r.path("evidenceVersion").asText("").isBlank()
                || !r.path("expectedVersion").isIntegralNumber() || r.path("expectedVersion").asLong()<0
                || !r.path("eventTimeMs").isIntegralNumber() || !r.path("expiresAtMs").isIntegralNumber()
                || r.path("expiresAtMs").asLong()<r.path("eventTimeMs").asLong()
                || !r.path("evidence").isObject() || !r.path("snapshot").isObject())
            throw new IllegalArgumentException("Invalid frozen review envelope");
        if (!workId(r).equals(r.path("requestId").asText()) || !r.path("requestId").equals(r.path("reviewId")))
            throw new IllegalArgumentException("Review identity differs from its frozen evidence");
        if (r.has("photo") && (!r.at("/photo/sha256").asText("").matches("[a-f0-9]{64}")
                || !r.at("/photo/eventId").equals(r.path("imageId"))))
            throw new IllegalArgumentException("Review media identity mismatch");
    }

    static JsonNode decode(String raw) throws Exception {
        try (var p = EmbeddedJob.JSON.createParser(raw)) {
            p.enable(com.fasterxml.jackson.core.JsonParser.Feature.STRICT_DUPLICATE_DETECTION);
            JsonNode obj=EmbeddedJob.JSON.readTree(p);
            if (obj==null || p.nextToken()!=null || !obj.isObject() || obj.size()!=2
                    || !Set.of("confirm","unchanged","defer").contains(obj.path("decision").asText(""))
                    || !obj.path("reason").isTextual() || obj.path("reason").asText().isBlank())
                throw new IllegalArgumentException("Invalid review decision or reason");
            return obj;
        }
    }

    static ObjectNode deferred(String reason) {
        return EmbeddedJob.JSON.createObjectNode().put("decision","defer").put("reason",reason);
    }

    static ObjectNode complete(ObjectNode r, JsonNode result) throws Exception {
        ObjectNode out=EmbeddedJob.JSON.createObjectNode();
        for (String n : new String[]{"requestId","reviewId","workType","snapshotId","snapshot","entityKey",
                "expectedVersion","evidenceVersion","evidence","eventTimeMs","expiresAtMs","templateVersion",
                "stageInputSha256","model_execution","generationVersion","imageId"})
            out.set(n,r.required(n));
        if (r.has("photo")) out.set("photo",r.get("photo"));
        out.put("event_type",DONE).put("schema_version","embedded-observation-review/1").put("status","ok");
        out.set("review",result);
        return out;
    }

    static void verifySaved(ObjectNode request, JsonNode saved) throws Exception {
        if (!DONE.equals(saved.path("event_type").asText()) || !"embedded-observation-review/1".equals(saved.path("schema_version").asText()))
            throw new IllegalStateException("Unexpected persisted review schema");
        for (String key : new String[]{"reviewId","entityKey","snapshot","generationVersion","evidenceVersion",
                "expectedVersion","templateVersion","eventTimeMs","expiresAtMs","requestId","photo"}) {
            if (!saved.path(key).equals(request.path(key))) throw new IllegalStateException("Persisted review differs on " + key);
        }
        if (!evidenceForModel(request).equals(evidenceForModel(saved))) throw new IllegalStateException("Persisted review evidence differs");
        decode(saved.required("review").toString());
    }
}
