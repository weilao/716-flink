package org.example.marine.embedded;

import cn.ship716.nav.agent.MotionProjectionTool;
import cn.ship716.nav.contract.*;
import cn.ship716.nav.fusion.*;
import cn.ship716.nav.fusion.EvidenceRingBuffer.Evidence;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import org.apache.flink.agents.api.*;
import org.apache.flink.agents.api.agents.Agent;
import org.apache.flink.agents.api.annotation.Action;
import org.apache.flink.agents.api.context.RunnerContext;

/** Terminal action. The authoritative fast lane still checks versions, expiry and entity conflicts. */
public final class ModelReviewAgent extends Agent {
    @Action(EventType.InputEvent)
    public static void completed(InputEvent event, RunnerContext ctx) throws Exception {
        var cfg=FusionConfig.fromJson(ctx.getConfig().getStr("embedded.review.fusion","{}")).validate();
        ctx.sendEvent(new OutputEvent(decide((String)event.getInput(),cfg)));
    }
    static String decide(String raw,FusionConfig cfg) throws Exception {
        JsonNode done=EmbeddedJob.JSON.readTree(raw);
        String id=WorkJournal.id(done);
        if (!ReviewWorkflow.DONE.equals(done.path("event_type").asText()) || !id.equals(done.path("reviewId").asText()))
            throw new IllegalArgumentException("Expected MODEL_REVIEW_DONE");
        JsonNode review=ReviewWorkflow.decode(done.required("review").toString());
        var frozen=done.required("evidence").required("reviewInput");
        var anomaly=frozen.required("anomaly");
        String attempt=frozen.required("attemptId").asText("");
        String entity=anomaly.path("canonicalEntityId").asText(anomaly.path("targetId").asText(""));
        if (entity.isBlank()) entity=anomaly.required("clipId").asText();
        long version=frozen.path("expectedEntityVersions").path(entity).asLong(anomaly.path("expectedVersion").asLong(0));
        if (attempt.isBlank() || !anomaly.required("eventTimeUs").isIntegralNumber()
                || !frozen.required("expiresAtUs").isIntegralNumber()
                || anomaly.path("eventTimeUs").asLong()/1000!=done.required("eventTimeMs").asLong()
                || frozen.path("expiresAtUs").asLong()/1000!=done.required("expiresAtMs").asLong()
                || !entity.equals(done.required("entityKey").asText())
                || !done.required("expectedVersion").isIntegralNumber() || version!=done.path("expectedVersion").asLong())
            throw new IllegalArgumentException("Review time, attempt or entity version differs from frozen observation");
        String vote=review.required("decision").asText();
        boolean missingRelink="OCCLUSION_RELINK".equals(anomaly.path("type").asText())
                && (!frozen.at("/evidenceBundle/hypothesis").isObject() || frozen.path("history").isEmpty());
        RevisionCommand cmd=null;
        if ("confirm".equals(vote) && !missingRelink)
            cmd=proposal(done,EmbeddedJob.JSON.treeToValue(frozen,ReviewInput.class),cfg);
        ObjectNode audit=EmbeddedJob.JSON.createObjectNode().put("reviewId",id).put("attempt_id",attempt)
                .put("scenario_id",anomaly.required("scenarioId").asText()).put("run_id",anomaly.required("runId").asText()).put("decision",vote)
                .put("reason",review.required("reason").asText()).put("evidenceVersion",done.required("evidenceVersion").asText())
                .put("status",cmd!=null?"PROPOSED":vote.equals("unchanged")?"UNCHANGED":"DEFERRED");
        if ("confirm".equals(vote) && cmd==null)
            audit.put("authorityReason",missingRelink?"missing_frozen_relink_evidence":"proposal_checks_failed");
        var submission=new RevisionTransport.Submission(attempt,cmd,audit.toString());
        var result=EmbeddedJob.JSON.createObjectNode().put("event_type","REVISION_DECISION").put("requestId",id);
        result.set("audit",audit); result.set("modelResult",done); result.set("submission",EmbeddedJob.JSON.valueToTree(submission));
        return result.toString();
    }
    private static RevisionCommand proposal(JsonNode done,ReviewInput input,FusionConfig cfg) {
        var a=input.anomaly();
        String entity=done.required("entityKey").asText();
        Long entityVersion=input.expectedEntityVersions().get(entity);
        if (a.expectedVersion()==null || a.targetId()==null
                || done.required("expectedVersion").asLong()!=(entityVersion!=null?entityVersion:a.expectedVersion()).longValue()) return null;
        String id=done.required("requestId").asText(), evidence=done.required("evidenceVersion").asText();
        List<String> refs=List.of("embedded-review/"+id,"evidence/"+evidence);
        if (a.type()==AnomalyEvent.Type.OCCLUSION_RELINK) return relink(done,input,cfg,refs);
        String operation;
        if (a.type()==AnomalyEvent.Type.MISSING_EVIDENCE) operation="ALERT_NOTE_MISSING";
        else if (a.type()==AnomalyEvent.Type.LATE_RADAR && a.radarSweep()!=null) {
            var match=new MotionProjectionTool().lateRadar(input,input.history(),cfg);
            if (match==null || !a.targetId().equals(match.evidence().track().targetId())) return null;
            operation="SUPPLEMENT_LATE_EVIDENCE";
        } else return null;
        return new RevisionCommand(a.scenarioId(),a.runId(),a.targetId(),a.expectedVersion(),a.eventTimeUs(),operation,
                refs.get(0),a.clipId(),id,null,null,null,a,id,null,a.eventTimeUs(),input.expiresAtUs(),
                null,entityVersion==null?Map.of():Map.of(entity,entityVersion),EmbeddedJob.JSON.createObjectNode().put("observation",done.at("/review/reason").asText()),
                refs,"embedded-review-v1",null);
    }
    private static Evidence latest(ReviewInput input,String id) {
        return input.history().stream().filter(e->e.track()!=null && e.bbox()!=null && id.equals(e.track().targetId())
                && e.track().eventTimeUs()<=input.anomaly().eventTimeUs())
                .max(Comparator.comparingLong(e->e.track().eventTimeUs())).orElse(null);
    }
    private static RevisionCommand relink(JsonNode done,ReviewInput in,FusionConfig cfg,List<String> refs) {
        var a=in.anomaly(); var bundle=in.evidenceBundle(); var pair=done.at("/evidence/comparison");
        if (!pair.isObject() || bundle==null || bundle.hypothesis()==null || !done.has("photo")
                || !done.at("/photo/sha256").equals(pair.path("sha256"))) return null;
        var h=bundle.hypothesis();
        String candidate=pair.path("candidateTrackId").asText(),target=a.targetId();
        if (!target.equals(pair.path("currentTrackId").asText()) || h.competing() || !List.of(candidate).equals(h.candidates())) return null;
        Evidence current=latest(in,target), former=latest(in,candidate);
        if (current==null || former==null || !pair.path("appearanceSimilarity").isNumber()) return null;
        var physics=new MotionProjectionTool().check(current,former,cfg);
        double visual=pair.get("appearanceSimilarity").asDouble();
        double joint=cfg.relinkPhysicsWeight*physics.physicsScore()+cfg.relinkVisualWeight*visual;
        if (!physics.feasible() || !Double.isFinite(visual) || visual<cfg.relinkMinVisualSim || visual>1
                || joint<Math.max(cfg.mergeRevisionMinConfidence,cfg.relinkMinJointScore)) return null;
        var now=in.submissionBinding()!=null?in.submissionBinding():current.track();
        var old=former.track(); var member=bundle.advisoryTopology().get(candidate);
        String survivor=member==null?old.canonicalEntityId():member.canonicalId(), source=now.canonicalEntityId();
        if (source==null || survivor==null || source.equals(survivor) || now.trackletIdentity()==null || old.trackletIdentity()==null
                || !bundle.entityVersions().keySet().containsAll(List.of(survivor,source))) return null;
        var versions=Map.of(survivor,bundle.entityVersions().get(survivor),source,bundle.entityVersions().get(source));
        Map<String,Long> reads=new TreeMap<>(), writes=new TreeMap<>();
        versions.forEach((k,v)->{reads.put("entity:"+k,v);writes.put("entity:"+k,v);});
        List<TargetInvariant.Binding> bindings=new ArrayList<>();
        for (TrackState t:List.of(now,old)) {
            var f=t.trackletIdentity(); reads.put("tracklet:"+f.trackletId(),f.trackletVersion());
            bindings.add(new TargetInvariant.Binding(t.targetId(),f.trackletId(),f.trackletVersion(),
                    t==old?survivor:source,t.trackPhase()));
        }
        var payload=EmbeddedJob.JSON.createObjectNode().put("survivorEntityId",survivor).put("sourceEntityId",source)
                .put("hypothesisId",h.id()).put("generation",h.generation()).put("candidateGraphEpoch",h.candidateGraphEpoch())
                .put("validUntil",h.validUntilUs()).put("relinkVisualScore",visual).put("relinkVisualMargin",visual)
                .put("relinkPhysicsFeasible",true).put("relinkPhysicsScore",physics.physicsScore())
                .put("relinkPhysicsGapUs",physics.dtUs()).put("relinkUsablePairs",1);
        payload.set("relinkReviewedCandidates",EmbeddedJob.JSON.valueToTree(h.candidates()));
        String id=WorkJournal.id(done);
        var scope=new RevisionCommand.RevisionScope("ENTITY",List.of(survivor,source),List.of(),bundle.windowStartUs(),a.eventTimeUs());
        var invariant=new TargetInvariant(bindings,scope.startUs(),scope.endUs(),TargetInvariant.digest(refs),reads,writes);
        return new RevisionCommand(a.scenarioId(),a.runId(),target,a.expectedVersion(),a.eventTimeUs(),RevisionCommand.MERGE_ENTITY,
                refs.get(0),a.clipId(),id,null,null,candidate,a,id,scope,a.eventTimeUs(),in.expiresAtUs(),joint,versions,payload,
                refs,"embedded-review-v1",null,invariant);
    }
}
