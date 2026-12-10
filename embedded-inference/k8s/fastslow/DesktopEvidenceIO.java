package cn.ship716.nav.cluster;

import cn.ship716.nav.agent.Phase2AsyncReviewFunction;
import cn.ship716.nav.contract.FusionConfig;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction;

final class DesktopEvidenceIO extends RichAsyncFunction<Tuple3<String,String,String>,Tuple3<String,String,String>> {
    private final Phase2AsyncReviewFunction review;
    private final String url, scenario, run, topic, model;
    DesktopEvidenceIO(FusionConfig fusion,String url,JsonNode config){
        this.url=url;
        scenario=config.required("scenarioId").asText();
        run=config.required("visualJobRunId").asText();
        topic=config.required("workTopic").asText();
        model=config.required("modelSha256").asText();
        review=new Phase2AsyncReviewFunction(fusion,url,"",true,false);
    }
    @Override public void open(OpenContext ctx) throws Exception {
        var timeout=Duration.ofSeconds(5);
        var client=HttpClient.newBuilder().connectTimeout(timeout).build();
        var check=HttpRequest.newBuilder(URI.create(url.replaceAll("/+$","")+"/health")).timeout(timeout).GET().build();
        var response=client.send(check,HttpResponse.BodyHandlers.ofString());
        var health=new ObjectMapper().readTree(response.body());
        if(response.statusCode()!=200 || !"flink-visual/1".equals(health.path("model_transport").asText())
                || !topic.equals(health.path("workTopic").asText()) || !run.equals(health.path("runId").asText())
                || !scenario.equals(health.path("scenarioId").asText()) || !model.equals(health.path("modelSha256").asText()))
            throw new IOException("Desktop evidence service must use this job's embedded model transport");
        review.setRuntimeContext(getRuntimeContext());review.open(ctx);
    }
    @Override public void asyncInvoke(Tuple3<String,String,String> row, ResultFuture<Tuple3<String,String,String>> result) throws Exception {
        review.asyncInvoke(row,result);
    }
    @Override public void timeout(Tuple3<String,String,String> row, ResultFuture<Tuple3<String,String,String>> result) throws Exception {
        review.timeout(row,result);
    }
    @Override public void close(){review.close();}
}
