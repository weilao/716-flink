package org.example.marine.embedded;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.ArrayList;

/** Run with java -ea. Covers replay ordering across the Kafka feedback boundary. */
public final class WorkJournalTest {
    private static final String reportId="1".repeat(64);
    private final ArrayList<String> feedback=new ArrayList<>();
    private WorkJournalSource.Ledger ledger=new WorkJournalSource.Ledger("{}");
    private long offset;

    private WorkJournalTest() throws Exception {}
    private static ObjectNode obj() { return EmbeddedJob.JSON.createObjectNode(); }
    private String append(String type,String id,JsonNode body) throws Exception {
        String result=ledger.accept(offset++,WorkJournal.row(type,id,body).toString(),feedback::add);
        ledger.next=offset;
        return result;
    }
    private void restart() throws Exception {
        ledger=new WorkJournalSource.Ledger(ledger.snapshot());
        assert ledger.next==offset;
    }
    private void seal() throws Exception {
        append("SEALED","",obj().put("count",ledger.seen.size()).put("digest",WorkJournal.hash(ledger.seen))
                .put("lastWorkOffset",offset-1));
    }
    private static ObjectNode review() throws Exception {
        var report=obj().put("snapshotId","frame").put("imageId","image").put("generationVersion","g");
        report.set("snapshot",obj()); report.set("summary",obj());
        var evidence=obj(); evidence.putObject("reviewInput").put("attemptId","delivery-a");
        return ReviewWorkflow.request(report,"contact",3,"v1",100,120,evidence,null);
    }
    private void check(boolean receiptFirst) throws Exception {
        var report=obj().put("requestId",reportId).put("workType","REPORT");
        assert append("WORK",reportId,report)!=null;
        assert append("WORK",reportId,report)==null;
        assert !ledger.complete();
        var work=review();
        String id=WorkJournal.id(work);
        assert append("WORK",id,work)!=null;
        append("ATTEMPT",id,EmbeddedJob.JSON.getNodeFactory().textNode("delivery-b"));
        assert feedback.isEmpty();
        seal();
        assert !ledger.complete();
        append("REPORT_DONE",reportId,report);
        restart();
        assert !ledger.complete();
        var ack=obj().put("commandId",id).put("finalized",true).put("status","rejected");
        if (receiptFirst) append("RECEIPT",id,ack);
        var decision=obj().put("requestId",id);
        var submission=decision.putObject("submission").put("reviewId","delivery-a").put("observation","{}");
        submission.putObject("command").put("commandId",id);
        append("REVIEW_DONE",id,decision);
        assert feedback.size()==1;
        var replay=EmbeddedJob.JSON.readTree(feedback.get(0));
        assert replay.required("reviewId").asText().equals("delivery-b");
        assert replay.at("/command/commandId").asText().equals(id);
        assert ledger.complete()==receiptFirst;
        restart();
        assert ledger.complete()==receiptFirst;
        append("RECEIPT",id,ack);
        assert ledger.complete();
        append("REPORT_DONE",reportId,report);
        assert ledger.complete();
        boolean rejected=false;
        try { append("WORK",reportId,report.put("changed",true)); }
        catch(java.io.IOException expected) { rejected=true; }
        assert rejected;
    }
    public static void main(String[] args) throws Exception {
        if (!WorkJournalTest.class.desiredAssertionStatus()) throw new IllegalStateException("Use -ea");
        new WorkJournalTest().check(true);
        new WorkJournalTest().check(false);
        var config=obj().put("modelRoute","embedded").put("inferenceBackend","vllm").put("modelSha256",reportId)
                .put("vllmModel","qwen").put("samplingMode","greedy").put("context",16384).put("maxTokens",512);
        var snapshot=obj().put("snapshot_id","frozen").put("time_basis","event");
        snapshot.putObject("inputs").putObject("optical").put("event_id","frame");
        snapshot.putObject("situation").putObject("ownship").putObject("position_wgs84");
        for(boolean explicitFalse:new boolean[]{false,true}){
            var original=config.deepCopy();
            if(explicitFalse) original.put("vllmPhotoInput",false);
            var mixed=original.deepCopy().put("vllmMixedInput",true).put("reviewImageMode","separate")
                    .put("photoDirectory","photos").put("photoMaxEdge",448);
            var originalVersion=FusedReplayJob.generationVersion(original,true);
            var mixedVersion=FusedReplayJob.generationVersion(mixed,true);
            assert originalVersion.equals(mixedVersion);
            var old=EmbeddedJob.JSON.readTree(FusedReplayJob.request(snapshot.toString(),originalVersion,null));
            var next=(ObjectNode)EmbeddedJob.JSON.readTree(FastSlowInputs.legacyReport(snapshot.toString(),mixedVersion,null));
            assert next.remove("workType").asText().equals("REPORT");
            assert old.equals(next) && old.get("requestId").asText().matches("[0-9a-f]{64}");
        }
        var oldSettings=obj().put("samplingMode","greedy");
        var newSettings=oldSettings.deepCopy().put("photoMaxEdge",448);
        assert AgentReportOperator.compatibleReplaySettings(newSettings,oldSettings,false);
        assert !AgentReportOperator.compatibleReplaySettings(newSettings,oldSettings,true);
        assert !AgentReportOperator.compatibleReplaySettings(newSettings,oldSettings.deepCopy().put("samplingMode","sample"),false);
        var empty=new WorkJournalTest();
        empty.seal();
        assert empty.ledger.complete();
        System.out.println("Passed: deduplication, seal, checkpoint restore, both receipt orders, alias retry, empty input, legacy report IDs (absent and false), per-request replay settings");
    }
}
