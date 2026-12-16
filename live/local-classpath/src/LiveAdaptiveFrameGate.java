package cn.ship716.nav.cluster;

import cn.ship716.nav.contract.DetectionResult;
import cn.ship716.nav.fusion.FastLaneEnvelope;
import com.fasterxml.jackson.databind.JsonNode;
import java.net.HttpURLConnection;
import java.net.URI;
import java.util.List;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Decide immediately before synchronous inference; a downstream queue cannot age an admitted frame. */
final class LiveAdaptiveFrameGate extends KeyedProcessFunction<org.apache.flink.api.java.tuple.Tuple2<String,String>,Tuple3<String,String,String>,Tuple3<String,String,String>> implements CheckpointedFunction {
    private static final Logger LOG = LoggerFactory.getLogger(LiveAdaptiveFrameGate.class);
    private final RichMapFunction<Tuple3<String,String,String>,Tuple3<String,String,String>> detector;
    private final int stride, catchupStride;
    private final long catchupMs, dropMs;
    private final String clockUrl, runId;
    private final LiveBridge bridge;
    private final boolean qualityEnabled;
    private final long admissionMs;
    private final double pace, initialMs;
    private transient LiveSamplingQuality quality;
    private transient double meanMs;
    private transient long lastSensorUs;
    private transient int baseStride, effectiveStride;
    private transient long clockBaseMs, clockBaseNs;
    private transient ValueState<Long> nextSeq;
    private transient ValueState<String> clip, previous;
    private transient ValueState<Boolean> mayCoast;
    private transient org.apache.flink.metrics.Counter expired, shed, inferred, coast, anchors, boosted;
    private transient long lastIndex, lastAge;

    LiveAdaptiveFrameGate(JsonNode cfg, RichMapFunction<Tuple3<String,String,String>,Tuple3<String,String,String>> detector) {
        this.detector=detector;
        bridge=new LiveBridge(cfg);
        qualityEnabled=LiveSamplingQuality.enabled(cfg);
        admissionMs=cfg.path("liveDetectorAdmissionMs").asLong(140);
        pace=cfg.path("livePace").asDouble(1);
        initialMs=cfg.path("liveInitialInferenceMs").asDouble(200);
        if (qualityEnabled && (pace<=0 || initialMs<=0 || admissionMs<=0))
            throw new IllegalArgumentException("Invalid live sampling configuration");
        stride=cfg.path("liveBaseStride").asInt(2);
        catchupStride=cfg.path("liveCatchupStride").asInt(4);
        catchupMs=cfg.path("liveCatchupLagMs").asLong(500);
        dropMs=cfg.path("liveDropLagMs").asLong(1800);
        if (stride<1 || catchupStride<1 || catchupMs<0 || dropMs<=catchupMs)
            throw new IllegalArgumentException("Invalid live adaptive sampling thresholds or strides");
        clockUrl=cfg.path("desktopVisualUrl").asText()+"/health";
        runId=cfg.required("runId").asText();
    }
    private void calibrateClock() {
        clockBaseNs=System.nanoTime();clockBaseMs=System.currentTimeMillis();
        long best=Long.MAX_VALUE;
        for (int i=0;i<3;i++) {
            HttpURLConnection c=null;
            try {
                c=(HttpURLConnection)URI.create(clockUrl).toURL().openConnection();
                c.setConnectTimeout(700);c.setReadTimeout(700);
                long t=System.nanoTime();JsonNode data;
                try(var in=c.getInputStream()){data=KafkaSupport.JSON.readTree(in);}
                long rtt=System.nanoTime()-t;
                if(runId.equals(data.path("runId").asText()) && data.path("serverTimeMs").canConvertToLong() && rtt<best){
                    clockBaseMs=data.get("serverTimeMs").asLong();clockBaseNs=t+rtt/2;best=rtt;
                }
            } catch(Exception e){ LOG.warn("Live publisher clock unavailable; using available clock estimate",e);break; }
            finally{if(c!=null)c.disconnect();}
        }
        LOG.info("live_camera_clock run={} calibrated={} rttNs={} offsetMs={}",runId,best!=Long.MAX_VALUE,best,nowMs()-System.currentTimeMillis());
    }
    private long nowMs(){return clockBaseMs+(System.nanoTime()-clockBaseNs)/1_000_000;}

    @Override public void initializeState(org.apache.flink.runtime.state.FunctionInitializationContext ctx) throws Exception {
        if(detector instanceof CheckpointedFunction function)function.initializeState(ctx);
    }
    @Override public void snapshotState(org.apache.flink.runtime.state.FunctionSnapshotContext ctx) throws Exception {
        if(detector instanceof CheckpointedFunction function)function.snapshotState(ctx);
    }

    @Override public void open(OpenContext ctx) throws Exception {
        var rt=getRuntimeContext();
        nextSeq=rt.getState(new ValueStateDescriptor<>("next-sequence",Long.class));
        clip=rt.getState(new ValueStateDescriptor<>("clip",String.class));
        previous=rt.getState(new ValueStateDescriptor<>("last-measurement",String.class));
        mayCoast=rt.getState(new ValueStateDescriptor<>("last-output-measured",Boolean.class));
        var metrics=rt.getMetricGroup();
        expired=metrics.counter("liveFramesExpired");
        shed=metrics.counter("liveFramesCatchupDropped");
        inferred=metrics.counter("liveFramesInferred");
        coast=metrics.counter("liveFramesCoasted");
        anchors=metrics.counter("liveFramesBridged");
        boosted=metrics.counter("liveFramesQualityBoosted");
        baseStride=effectiveStride=stride;
        metrics.gauge("liveBaseStride",()->baseStride);
        metrics.gauge("liveQualityStride",()->effectiveStride);
        metrics.gauge("liveBridgeIntervalUs",()->bridge.intervalUs);
        metrics.gauge("liveLastInferredFrame",()->lastIndex);
        metrics.gauge("liveLastInferenceAgeMs",()->lastAge);
        calibrateClock();
        detector.setRuntimeContext(rt);
        detector.open(ctx);
        if (qualityEnabled) {
            quality=new LiveSamplingQuality(runId,admissionMs);
            meanMs=initialMs;
        }
    }
    @Override public void close() throws Exception {
        if (quality!=null)quality.close();
        detector.close();
    }

    enum Action {INFER, COAST, EXPIRED, SKIP, BRIDGE}
    // Two nominations 83 ms apart on a 115 ms detector otherwise queue up,
    // then alternate between admission and rejection. Delay at most one
    // frame when the measured service time exceeds the normal interval.
    static int capacityStride(int base, int requested, int gap, long elapsedUs, double pace, double serviceMs) {
        if (base != 2 || gap <= 0 || elapsedUs <= 0 || serviceMs <= 0) return requested;
        double periodMs = elapsedUs / (1000.0 * gap * pace);
        return serviceMs > base * periodMs ? base + 1 : requested;
    }
    Action choose(boolean first, int index, long age, boolean lastMeasured) {
        if (bridge.expired(age)) return Action.EXPIRED;
        if (first) return Action.INFER;
        if (age>=catchupMs) return index%catchupStride==0 ? Action.INFER : Action.SKIP;
        return index%stride!=0 && lastMeasured ? Action.COAST : Action.INFER;
    }
    @Override public void processElement(Tuple3<String,String,String> row,Context ctx,
            Collector<Tuple3<String,String,String>> out) throws Exception {
        if (!FastLaneEnvelope.isEnvelope(row.f2)) {out.collect(row);return;}
        var env=FastLaneEnvelope.decode(KafkaSupport.JSON,row.f2);
        var frame=env.event().frame();
        Long n=nextSeq.value();
        long seq=n==null?0:n;
        var kept=new FastLaneEnvelope(seq,env.event(),env.detection(),env.orderedLane(),env.uniqueImageTimes());
        if (frame==null) {
            if (env.event().boundary()!=null) {
                clip.clear();previous.clear();mayCoast.clear();lastSensorUs=0;
                if(quality!=null)quality.reset(null);
            }
            out.collect(Tuple3.of(row.f0,row.f1,FastLaneEnvelope.encode(KafkaSupport.JSON,kept)));
        } else {
            if (ctx.timestamp()==null || ctx.timestamp()<=0) throw new IllegalStateException("Missing camera publish time");
            long now=nowMs(),age=now-ctx.timestamp();
            boolean first=!frame.clipId().equals(clip.value());
            var prior=first || previous.value()==null?null:KafkaSupport.JSON.readTree(previous.value());
            Action action=choose(first,frame.frameIndex(),age,Boolean.TRUE.equals(mayCoast.value()));
            boolean extra=false;
            if (quality!=null) {
                if(first || lastSensorUs==0)quality.reset(frame.clipId());
                lastSensorUs=frame.eventTimeUs();
                baseStride=stride;
                effectiveStride=age>=catchupMs?catchupStride:baseStride;
                if(prior!=null && age<catchupMs) {
                    int gap=frame.frameIndex()-prior.required("frameIndex").asInt();
                    effectiveStride=quality.stride(frame.clipId(),frame.eventTimeUs(),baseStride,now,age);
                    effectiveStride=capacityStride(baseStride,effectiveStride,gap,
                            frame.eventTimeUs()-prior.required("eventTimeUs").asLong(),pace,meanMs);
                    action=gap>=effectiveStride ? Action.INFER : Action.COAST;
                    extra=action==Action.INFER && gap<baseStride;
                }
            }
            if (bridge.catchingUp(age)) {
                action=prior==null || frame.frameIndex()-prior.required("frameIndex").asInt()>=catchupStride
                        || bridge.due(prior.required("eventTimeUs").asLong(),frame.eventTimeUs())
                        ? Action.BRIDGE : Action.SKIP;
            }
            if (action==Action.EXPIRED) {
                expired.inc();clip.clear();previous.clear();mayCoast.clear();lastSensorUs=0;return;
            }
            if (age<catchupMs && prior!=null && prior.path("bridge").asBoolean()) action=Action.INFER;
            if (action==Action.SKIP) {shed.inc();return;}
            clip.update(frame.clipId());
            if (action==Action.COAST) {
                var skipped=new DetectionResult(frame.scenarioId(),frame.runId(),frame.eventTimeUs(),frame.emittedAtUs(),
                        List.of(),0,"skipped","live-coast");
                out.collect(Tuple3.of(row.f0,row.f1,FastLaneEnvelope.encode(KafkaSupport.JSON,kept.withDetection(skipped))));
                mayCoast.update(false);coast.inc();
            } else {
                var pair=KafkaSupport.JSON.createObjectNode().put("wire",FastLaneEnvelope.encode(KafkaSupport.JSON,kept))
                        .put("clipFirst",first).put("publishedAtMs",ctx.timestamp());
                if(action==Action.BRIDGE){pair.put("liveBridge",true);anchors.inc();}
                if(quality!=null)quality.admitted(now,1.25*meanMs,extra);
                if(extra)boosted.inc();
                long started=System.nanoTime();
                var measured=detector.map(Tuple3.of(row.f0,row.f1,pair.toString()));
                double serviceMs=(System.nanoTime()-started)/1e6;
                var result=FastLaneEnvelope.decode(KafkaSupport.JSON,measured.f2).detection();
                boolean ok="ok".equals(result.status()) || "cached".equals(result.status());
                if (quality!=null && ok && result.inferenceMs()>0)
                    meanMs=.875*meanMs+.125*Math.max(result.inferenceMs(),serviceMs/1.25);
                mayCoast.update(ok);
                if (ok) previous.update(KafkaSupport.JSON.createObjectNode().put("path",frame.frameRef())
                        .put("eventTimeUs",frame.eventTimeUs()).put("frameIndex",frame.frameIndex())
                        .put("bridge",action==Action.BRIDGE).toString());
                else previous.clear();
                if ("live_frame_skipped".equals(result.status())) {
                    expired.inc();
                    clip.clear();lastSensorUs=0;
                } else {
                    inferred.inc();lastIndex=frame.frameIndex();lastAge=age;
                    if (inferred.getCount()==1 || inferred.getCount()%100==0)
                        LOG.info("live_adaptive_infer run={} frame={} ageMs={} expired={} catchup={} coast={}",
                                runId,lastIndex,age,expired.getCount(),shed.getCount(),coast.getCount());
                }
                out.collect(measured);
            }
        }
        nextSeq.update(seq+1);
    }
}
