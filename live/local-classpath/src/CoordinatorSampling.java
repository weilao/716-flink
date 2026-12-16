package cn.ship716.nav.cluster;
import cn.ship716.nav.contract.DetectionResult;
import cn.ship716.nav.fusion.FastLaneEnvelope;
import cn.ship716.nav.fusion.FastLaneFusionFunction;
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
final class CoordinatorSampling extends KeyedProcessFunction<Tuple2<String,String>,Tuple3<String,String,String>,Tuple2<Tuple3<String,String,String>,byte[]>> {
    static final OutputTag<Tuple3<String,String,String>> DIRECT = new OutputTag<>("sampled-controls-and-coasts"){};
    static final ConcurrentHashMap<String,Double> meanMs=new ConcurrentHashMap<>();
    static final class Feedback extends RichMapFunction<Tuple3<String,String,String>,Tuple3<String,String,String>> {
        public Tuple3<String,String,String> map(Tuple3<String,String,String> row) throws Exception {
            var det=FastLaneEnvelope.decode(KafkaSupport.JSON,row.f2).detection();
            if(det!=null && "ok".equals(det.status()) && det.inferenceMs()>0) {
                meanMs.merge(row.f1,det.inferenceMs(),(avg,ms)->.875*avg+.125*ms);
            }
            return row;
        }
    }
    final String run; final double pace, initial; final int stride, light; final long catchup, drop;
    final LiveBridge bridge;
    final boolean qualityEnabled;
    final int detectors;
    final long admissionMs;
    private final String mediaDirectory;
    private transient java.nio.file.Path media;
    transient LiveSamplingQuality quality;
    transient ValueState<Long> seq;
    transient ValueState<String> previous;
    transient long lastSensor;
    transient int effectiveStride;
    transient org.apache.flink.metrics.Counter expired, coasts, skipped, sent, anchors, boosted;
    CoordinatorSampling(JsonNode c){
        mediaDirectory=LiveCameraTransfer.directory(c);
        bridge=new LiveBridge(c);
        qualityEnabled=LiveSamplingQuality.enabled(c);
        detectors=c.path("opticalParallelism").asInt(1);
        admissionMs=c.path("liveDetectorAdmissionMs").asLong(140);
        run=c.required("runId").asText();pace=c.path("livePace").asDouble(1);
        initial=c.path("liveInitialInferenceMs").asDouble(200);
        catchup=c.path("liveCatchupLagMs").asLong(500);drop=c.path("liveDropLagMs").asLong(1800);
        stride=c.path("liveBaseStride").asInt(2);
        light=c.path("liveCatchupStride").asInt(4);
        if(pace<=0||initial<=0||stride<1||light<1||drop<=catchup||catchup<=0)throw new IllegalArgumentException("invalid live sampling configuration");
    }
    public void open(OpenContext ctx) throws Exception {
        if(mediaDirectory!=null)media=java.nio.file.Path.of(mediaDirectory).toRealPath();
        var rt=getRuntimeContext();seq=rt.getState(new ValueStateDescriptor<>("sequence",Long.class));
        previous=rt.getState(new ValueStateDescriptor<>("previous-request",String.class));
        var g=rt.getMetricGroup();
        g.gauge("liveBaseStride",()->stride);g.gauge("liveMeasuredInferenceMs",()->meanMs.getOrDefault(run,0d));
        anchors=g.counter("liveFramesBridged");
        boosted=g.counter("liveFramesQualityBoosted");
        g.gauge("liveQualityStride",()->effectiveStride);
        g.gauge("liveBridgeIntervalUs",()->bridge.intervalUs);
        expired=g.counter("liveFramesExpired");coasts=g.counter("liveFramesCoasted");skipped=g.counter("liveFramesCatchupDropped");sent=g.counter("liveFramesAdmitted");
        if (qualityEnabled) quality=new LiveSamplingQuality(run,admissionMs);
    }
    public void close(){
        if (quality!=null) quality.close();
        meanMs.remove(run);
    }
    public void processElement(Tuple3<String,String,String> row,Context ctx,Collector<Tuple2<Tuple3<String,String,String>,byte[]>> out)throws Exception {
        if(!FastLaneEnvelope.isEnvelope(row.f2)){ctx.output(DIRECT,row);return;}
        var e=FastLaneEnvelope.decode(KafkaSupport.JSON,row.f2);var f=e.event().frame();
        long next=seq.value()==null?0:seq.value();
        var kept=new FastLaneEnvelope(next,e.event(),e.detection(),e.orderedLane(),e.uniqueImageTimes());
        if(f==null){
            if(e.event().boundary()!=null){
                previous.clear();lastSensor=0;
                if(quality!=null)quality.reset(null);
            }
            ctx.output(DIRECT,Tuple3.of(row.f0,row.f1,FastLaneEnvelope.encode(KafkaSupport.JSON,kept)));
        } else {
            if(ctx.timestamp()==null||ctx.timestamp()<=0)throw new IllegalStateException("Missing publisher clock");
            long now=System.currentTimeMillis(),age=now-ctx.timestamp();
            // Not admitted, so never consume a fusion sequence number, even for a clip's first row.
            if(bridge.expired(age)){expired.inc();previous.clear();lastSensor=0;return;}
            var prev=previous.value()==null?null:KafkaSupport.JSON.readTree(previous.value());
            boolean first=prev==null||!f.clipId().equals(prev.path("clipId").asText());
            if(quality!=null && (first || lastSensor==0))quality.reset(f.clipId());
            lastSensor=f.eventTimeUs();
            // This is the coordinator's aggregate budget. Each worker still
            // checks the actual frame age immediately before invoking YOLO.
            double perFrameMs=meanMs.getOrDefault(run,initial)/detectors;
            double serviceMs=1.25*perFrameMs;
            int step=age>=catchup?light:stride;
            // The last admitted observation lives in keyed state and survives TM replacement.
            // Keep bridging into the first fresh frame, without waiting for a modulo boundary.
            long since=first?Long.MIN_VALUE:prev.path("bridgeSinceUs").asLong(Long.MIN_VALUE);
            boolean sparse=bridge.catchingUp(age);
            boolean transition=!first && !sparse && age<catchup && since!=Long.MIN_VALUE;
            boolean anchor=sparse && (first || f.frameIndex()-prev.required("frameIndex").asInt()>=light
                    || bridge.due(prev.path("eventTimeUs").asLong(),f.eventTimeUs()));
            boolean due=f.frameIndex()%step==0, extra=false;
            effectiveStride=step;
            if(quality!=null && !first && !sparse && !transition && age<catchup) {
                // Count from the last actual admission. A burst must not be
                // followed by another inference just to hit a modulo boundary.
                int gap=f.frameIndex()-prev.path("frameIndex").asInt();
                effectiveStride=quality.stride(f.clipId(),f.eventTimeUs(),stride,now,age);
                if (detectors==1 || pace>1)
                    effectiveStride=LiveAdaptiveFrameGate.capacityStride(stride,effectiveStride,gap,
                            f.eventTimeUs()-prev.required("eventTimeUs").asLong(),pace,perFrameMs);
                due=gap>=effectiveStride;
                extra=due && gap<stride;
            }
            if(!first && !transition && !anchor && (sparse || !due)){
                if(age>=catchup){skipped.inc();return;}
                var coast=new DetectionResult(f.scenarioId(),f.runId(),f.eventTimeUs(),f.emittedAtUs(),List.of(),0,"skipped","live-coast");
                ctx.output(DIRECT,Tuple3.of(row.f0,row.f1,FastLaneEnvelope.encode(KafkaSupport.JSON,kept.withDetection(coast))));
                coasts.inc();
            } else {
                String wire=FastLaneEnvelope.encode(KafkaSupport.JSON,kept);
                if (detectors>1) ctx.output(DIRECT,Tuple3.of(row.f0,row.f1,FastLaneFusionFunction.DETECTION_PENDING+wire));
                var pair=KafkaSupport.JSON.createObjectNode().put("wire",wire)
                        .put("publishedAtMs",ctx.timestamp()).put("clipFirst",first).put("forceFresh",transition);
                if(anchor){pair.put("liveBridge",true);anchors.inc();}
                // CameraMap pairs only successful measurements after its final age gate.
                if(quality!=null)quality.admitted(now,serviceMs,extra);
                if(extra)boosted.inc();
                previous.update(KafkaSupport.JSON.createObjectNode().put("path",f.frameRef()).put("clipId",f.clipId())
                        .put("eventTimeUs",f.eventTimeUs()).put("frameIndex",f.frameIndex())
                        .put("bridgeSinceUs",sparse?f.eventTimeUs():Long.MIN_VALUE).toString());
                byte[] jpeg=LiveCameraTransfer.read(media,f.frameRef());
                sent.inc();out.collect(Tuple2.of(Tuple3.of(row.f0,row.f1,pair.toString()),jpeg));
            }
        }
        seq.update(next+1);
    }
}
