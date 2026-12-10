package org.example.marine.embedded;

import cn.ship716.nav.contract.*;
import cn.ship716.nav.fusion.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.*;

/** Fixed MODEL_REVIEW_DONE input. Verifies action, command, and actual desktop authority receipt separately from model accuracy. */
public final class AuthorityAcceptance {
    private static ObjectNode obj() { return EmbeddedJob.JSON.createObjectNode(); }
    private static void check(boolean pass,Object msg) { if (!pass) throw new AssertionError(msg); }
    private static JsonNode decide(ObjectNode work,String vote,FusionConfig cfg) throws Exception {
        ReviewWorkflow.validate(work);
        return EmbeddedJob.JSON.readTree(ModelReviewAgent.decide(completed(work,vote).toString(),cfg));
    }
    private static ObjectNode completed(ObjectNode work,String vote) throws Exception {
        ObjectNode stage=work.deepCopy();
        stage.put("stageInputSha256",ReviewWorkflow.digest(work));
        stage.putObject("model_execution").put("fixture",true);
        return ReviewWorkflow.complete(stage,obj().put("decision",vote).put("reason","Fixed verdict for the authority test"));
    }
    private static ObjectNode sceneRequest(ReviewInput r) throws Exception {
        var a=r.anomaly();
        var report=obj().put("snapshotId",r.reviewId()).put("imageId",r.reviewId()).put("generationVersion","authority-test/1");
        report.set("snapshot",obj()); report.set("summary",obj());
        var evidence=obj(); evidence.set("reviewInput",EmbeddedJob.JSON.valueToTree(r));
        String sha=EmbeddedJob.hash("authority-fixture-picture".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        evidence.putObject("comparison").put("candidateTrackId",a.candidateTrackId()).put("currentTrackId",a.targetId())
                .put("sha256",sha).put("appearanceSimilarity",.95);
        var photo=obj().put("eventId",r.reviewId()).put("sha256",sha);
        var entity=r.submissionBinding().canonicalEntityId();
        return ReviewWorkflow.request(report,entity,r.expectedEntityVersions().get(entity),ReviewWorkflow.digest(evidence),
            a.eventTimeUs()/1000,r.expiresAtUs()/1000,evidence,photo);
    }
    private static RevisionCommand command(JsonNode decision) throws Exception {
        JsonNode c=decision.at("/submission/command");
        check(c.isObject(),decision.required("audit"));
        return EmbeddedJob.JSON.treeToValue(c,RevisionCommand.class);
    }
    public static void main(String[] args) throws Exception {
        ObjectNode evidence=obj().put("isFixedModelVerdict",true);
        var historical=(ObjectNode)EmbeddedJob.JSON.readTree(Files.readAllBytes(Path.of(args[0])));
        var scene=new AuthorityScene();
        var outcomes=evidence.putObject("historicalReconstructedCase");
        for(String vote:new String[]{"confirm","unchanged","defer"}) {
            var row=decide(historical,vote,scene.config);
            check(row.at("/submission/command").isNull(),row);
            outcomes.set(vote,row.required("audit"));
        }
        for (String key:new String[]{"expectedVersion","entityKey","eventTimeMs"}) {
            var invalid=completed(historical,"unchanged");
            if (key.equals("entityKey")) invalid.put(key,"different entity");
            else invalid.put(key,invalid.path(key).asLong()+1);
            try {
                ModelReviewAgent.decide(invalid.toString(),scene.config);
                throw new AssertionError("A conflicting frozen header was accepted: "+key);
            } catch(IllegalArgumentException expected) {
                check(expected.getMessage().contains("differs from frozen"),expected);
            }
        }
        outcomes.put("headerBindingValidatedBeforeNoCommand",true);
        var input=scene.freeze();
        var req=sceneRequest(input);
        var decision=decide(req,"confirm",scene.config);
        RevisionCommand cmd=command(decision);
        check(req.path("requestId").asText().equals(cmd.commandId()),cmd.commandId());
        RevisionReceipt applied=scene.submit(cmd);
        check(RevisionReceipt.APPLIED.equals(applied.status()),applied);
        int changed=scene.committedChanges();
        RevisionCommand retry=command(decide(req,"confirm",scene.config));
        check(retry.commandId().equals(cmd.commandId()),retry);
        RevisionReceipt replay=scene.submit(retry);
        check("duplicate".equals(replay.status()) && scene.committedChanges()==changed && changed==1
                && replay.afterVersions().equals(applied.afterVersions()),replay);

        // A second logical verdict on the same frozen bindings reaches the already-revised authoritative state.
        var raw=(ObjectNode)EmbeddedJob.JSON.valueToTree(cmd);
        raw.put("commandId","test-stale-"+cmd.commandId()).put("revisionId","test-stale-"+cmd.revisionId());
        var stale=scene.submit(EmbeddedJob.JSON.treeToValue(raw,RevisionCommand.class));
        check(RevisionReceipt.REJECTED.equals(stale.status()) && "invariant_conflict".equals(stale.reason())
                && "entity_binding".equals(stale.decisionAudit().field()) && scene.committedChanges()==changed,stale);

        var after = new AuthorityScene();
        var beforeDeadline=after.freeze();
        RevisionCommand delayed=command(decide(sceneRequest(beforeDeadline),"confirm",after.config));
        after.after(delayed.expiresAtUs());
        RevisionReceipt expired=after.submit(delayed);
        check(RevisionReceipt.EXPIRED.equals(expired.status()) && after.committedChanges()==0,expired);
        var receipts=evidence.putObject("reproducibleDesktopEngineScene");
        receipts.put("source","FusionEngineContinuityTest committedMergePreservesEntityAndActiveAlertAcrossTrackletRotation");
        receipts.put("appearanceSimilarityIsTestInput",true).put("physicalCommitCountAfterReplay",changed);
        receipts.set("command",EmbeddedJob.JSON.valueToTree(cmd));
        for(var p:java.util.Map.of("applied",applied,"duplicate",replay,"stale",stale,"expired",expired).entrySet())
            receipts.set(p.getKey(),EmbeddedJob.JSON.valueToTree(p.getValue()));
        Files.writeString(Path.of(args[1]),EmbeddedJob.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(evidence));
        System.out.println("PASS historical fixed votes, actual authority applied -> duplicate, stale bindings rejected, expired write rejected");
    }
}
