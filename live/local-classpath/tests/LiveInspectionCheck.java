package org.example.marine.embedded;

import cn.ship716.nav.agent.Phase2AsyncReviewFunction;
import cn.ship716.nav.contract.FusionConfig;
import cn.ship716.nav.fusion.ReviewInput;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.streaming.api.functions.async.CollectionSupplier;
import org.apache.flink.streaming.api.functions.async.ResultFuture;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collection;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/** Optional loopback fixture driven by section_review.py, consuming actual frozen ReviewInput rows. */
public final class LiveInspectionCheck {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final class Result implements ResultFuture<Tuple3<String,String,String>> {
        final CompletableFuture<String> body = new CompletableFuture<>();
        public void complete(Collection<Tuple3<String,String,String>> answers) {
            if (answers.size()!=1) throw new AssertionError("expected one result");
            body.complete(answers.iterator().next().f2);
        }
        public void completeExceptionally(Throwable error) { body.completeExceptionally(error); }
        public void complete(CollectionSupplier<Tuple3<String,String,String>> supplier) {
            try { complete(supplier.get()); } catch(Exception failure) { completeExceptionally(failure); }
        }
    }
    public static void main(String[] args) throws Exception {
        int port=Integer.parseInt(args[0]);
        var cfg=FusionConfig.fromJson(FastSlowEmbeddedJob.liveFusion(
                JSON.createObjectNode().put("mediaMode","live").put("bounded",false),"{}")).validate();
        var io=new Phase2AsyncReviewFunction(cfg,"http://127.0.0.1:"+port,"",true,false);
        io.open(null);
        int count=0, relinks=0;
        try {
            for (int i=1;i<args.length;i++) for (String raw : Files.readAllLines(Path.of(args[i]))) {
                var input=JSON.readValue(raw,ReviewInput.class);
                var event=input.anomaly();
                var result=new Result();
                io.asyncInvoke(Tuple3.of(event.scenarioId(),event.runId(),
                        JSON.writeValueAsString(Map.of("kind",event.type().name(),"body",raw))),result);
                var answer=JSON.readTree(JSON.readTree(result.body.get(12,TimeUnit.SECONDS)).required("body").asText());
                var audit=answer.required("review");
                if(event.type()==cn.ship716.nav.contract.AnomalyEvent.Type.OCCLUSION_RELINK) {
                    if(!input.reviewId().equals(audit.path("review_id").asText()))
                        throw new AssertionError("Review ID mismatch: "+audit);
                    System.out.println("relink "+input.reviewId()+" "+audit.path("decision").asText()
                            +" "+audit.path("abstain_reason").asText()+" command="+answer.hasNonNull("command"));
                    relinks++;
                    continue;
                }
                if(answer.hasNonNull("command") || !"ADVISORY".equals(audit.path("decision").asText())
                        || !audit.path("review_id").asText().equals(input.reviewId())
                        || !audit.path("target_id").asText().equals(event.targetId())
                        || audit.path("evidence_frame").asInt()>audit.path("trigger_frame").asInt()
                        || audit.path("evidence_frame").asInt()<=0)
                    throw new AssertionError(audit.toString());
                var response=audit.required("inspection").deepCopy();
                ((com.fasterxml.jackson.databind.node.ObjectNode)response).remove(java.util.List.of("backend","run_id","inference_ms"));
                VisualJournal.validate(response,JSON.createObjectNode().put("phase","inspection"));
                count++;
            }
        } finally {io.close();}
        if(count==0)throw new AssertionError("no input");
        System.out.println(count+" loopback inspections completed, advisory only, "+relinks+" relink samples evaluated");
    }
}
