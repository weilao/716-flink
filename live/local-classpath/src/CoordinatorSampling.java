package cn.ship716.nav.cluster;
import cn.ship716.nav.contract.DetectionResult;
import cn.ship716.nav.fusion.FastLaneEnvelope;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/** Real measurements return to the single coordinator. This advisory EWMA can cold start after a failure. */
final class CoordinatorSampling extends KeyedProcessFunction<Tuple2<String,String>,Tuple3<String,String,String>,Tuple3<String,String,String>> {
    static final OutputTag<Tuple3<String,String,String>> DIRECT = new OutputTag<>("sampled-controls-and-coasts"){};
    static final ConcurrentHashMap<String,Double> meanMs=new ConcurrentHashMap<>();
    static final class Feedback extends RichMapFunction<Tuple3<String,String,String>,Tuple3<String,String,String>> {
        public Tuple3<String,String,String> map(Tuple3<String,String,String> row) throws Exception {
            var det=FastLaneEnvelope.decode(KafkaSupport.JSON,row.f2).detection();
            if(det!=null && "ok".equals(det.status()) && det.inferenceMs()>0)
                meanMs.merge(row.f1,det.inferenceMs(),(avg,ms)->.875*avg+.125*ms);
            return row;
        }
    }
    final String run; final double pace, initial; final int light; final long catchup, drop;
    transient ValueState<Long> seq;
    transient ValueState<String> previous;
    transient long lastSensor;
    transient double frameMs;
    transient int stride;
    transient org.apache.flink.metrics.Counter expired, coasts, skipped, sent;
    CoordinatorSampling(JsonNode c){
        run=c.required("runId").asText();pace=c.path("livePace").asDouble(1);
        initial=c.path("liveInitialInferenceMs").asDouble(200);
        catchup=c.path("liveCatchupLagMs").asLong(500);drop=c.path("liveDropLagMs").asLong(1800);
        light=c.path("liveCatchupStride").asInt(4);
        if(pace<=0||initial<=0||light<1||drop<=catchup||catchup<=0)throw new IllegalArgumentException("invalid live sampling configuration");
    }
    public void open(OpenContext ctx) throws Exception {
        var rt=getRuntimeContext();seq=rt.getState(new ValueStateDescriptor<>("sequence",Long.class));
        previous=rt.getState(new ValueStateDescriptor<>("previous-request",String.class));
        frameMs=40/pace;var g=rt.getMetricGroup();
        g.gauge("liveBaseStride",()->stride);g.gauge("liveMeasuredInferenceMs",()->meanMs.getOrDefault(run,0d));
        expired=g.counter("liveFramesExpired");coasts=g.counter("liveFramesCoasted");skipped=g.counter("liveFramesCatchupDropped");sent=g.counter("liveFramesAdmitted");
    }
    public void close(){meanMs.remove(run);}
    public void processElement(Tuple3<String,String,String> row,Context ctx,Collector<Tuple3<String,String,String>> out)throws Exception {
        if(!FastLaneEnvelope.isEnvelope(row.f2)){ctx.output(DIRECT,row);return;}
        var e=FastLaneEnvelope.decode(KafkaSupport.JSON,row.f2);var f=e.event().frame();
        long next=seq.value()==null?0:seq.value();
        var kept=new FastLaneEnvelope(next,e.event(),e.detection(),e.orderedLane(),e.uniqueImageTimes());
        if(f==null){
            if(e.event().boundary()!=null){previous.clear();lastSensor=0;}
            ctx.output(DIRECT,Tuple3.of(row.f0,row.f1,FastLaneEnvelope.encode(KafkaSupport.JSON,kept)));
        } else {
            if(ctx.timestamp()==null||ctx.timestamp()<=0)throw new IllegalStateException("Missing publisher clock");
            long age=System.currentTimeMillis()-ctx.timestamp();
            double dt=(f.eventTimeUs()-lastSensor)/1000d/pace;
            if(lastSensor!=0&&dt>=3&&dt<=300)frameMs=.875*frameMs+.125*dt;
            lastSensor=f.eventTimeUs();
            var prev=previous.value()==null?null:KafkaSupport.JSON.readTree(previous.value());
            boolean first=prev==null||!f.clipId().equals(prev.path("clipId").asText());
            stride=Math.max(2,(int)Math.ceil(1.25*meanMs.getOrDefault(run,initial)/frameMs));
            int step=age>=catchup?Math.max(stride,light):stride;
            if(!first&&age>=drop){expired.inc();return;}
            if(!first&&f.frameIndex()%step!=0){
                if(age>=catchup){skipped.inc();return;}
                var coast=new DetectionResult(f.scenarioId(),f.runId(),f.eventTimeUs(),f.emittedAtUs(),List.of(),0,"skipped","live-coast");
                ctx.output(DIRECT,Tuple3.of(row.f0,row.f1,FastLaneEnvelope.encode(KafkaSupport.JSON,kept.withDetection(coast))));
                coasts.inc();
            } else {
                var pair=KafkaSupport.JSON.createObjectNode().put("wire",FastLaneEnvelope.encode(KafkaSupport.JSON,kept))
                        .put("publishedAtMs",ctx.timestamp()).put("clipFirst",first);
                if(!first && f.frameIndex()>prev.path("frameIndex").asInt() &&
                   f.frameIndex()-prev.path("frameIndex").asInt()<4 && f.eventTimeUs()>prev.path("eventTimeUs").asLong() &&
                   f.eventTimeUs()-prev.path("eventTimeUs").asLong()<180000)pair.set("previous",prev);
                previous.update(KafkaSupport.JSON.createObjectNode().put("path",f.frameRef()).put("clipId",f.clipId())
                        .put("eventTimeUs",f.eventTimeUs()).put("frameIndex",f.frameIndex()).toString());
                sent.inc();out.collect(Tuple3.of(row.f0,row.f1,pair.toString()));
            }
        }
        seq.update(next+1);
    }
}