package cn.ship716.nav.cluster;

import cn.ship716.nav.contract.FusionConfig;
import cn.ship716.nav.fusion.FastLaneFusionFunction;
import com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.streaming.api.datastream.AsyncDataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import java.util.HashMap;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/** Exposes the desktop replay sources and authoritative fusion without their HTTP model route. */
public final class DesktopLaneHooks {
    /** Pair before redistribution so each detector receives the actual preceding sensor frame. */
    private static final class LiveFramePair extends org.apache.flink.streaming.api.functions.KeyedProcessFunction<
            String,Tuple3<String,String,String>,Tuple3<String,String,String>> {
        private transient org.apache.flink.api.common.state.ValueState<String> previous;
        public void open(org.apache.flink.api.common.functions.OpenContext ignored) {
            previous=getRuntimeContext().getState(new org.apache.flink.api.common.state.ValueStateDescriptor<>("previous-frame",String.class));
        }
        public void processElement(Tuple3<String,String,String> row,Context ctx,
                org.apache.flink.util.Collector<Tuple3<String,String,String>> out) throws Exception {
            var frame=cn.ship716.nav.fusion.FastLaneEnvelope.decode(KafkaSupport.JSON,row.f2).event().frame();
            var pair=KafkaSupport.JSON.createObjectNode().put("wire",row.f2);
            if(ctx.timestamp()!=null)pair.put("publishedAtMs",ctx.timestamp());
            if(previous.value()!=null){
                var p=KafkaSupport.JSON.readTree(previous.value());
                long gap=frame.eventTimeUs()-p.path("eventTimeUs").asLong();
                if(frame.clipId().equals(p.path("clipId").asText()) && frame.frameIndex()==p.path("frameIndex").asInt()+1
                        && gap>0 && gap<=500000) pair.set("previous",p);
            }
            previous.update(KafkaSupport.JSON.createObjectNode().put("path",frame.frameRef()).put("clipId",frame.clipId())
                    .put("eventTimeUs",frame.eventTimeUs()).put("frameIndex",frame.frameIndex()).toString());
            out.collect(Tuple3.of(row.f0,row.f1,pair.toString()));
        }
    }
    private static WatermarkStrategy<Tuple3<String,String,String>> timestamps(boolean bounded, boolean image, boolean useCaptureClock) {
        if(bounded) return WatermarkStrategy.noWatermarks();
        WatermarkStrategy<Tuple3<String,String,String>> sensing = ctx -> new org.apache.flink.api.common.eventtime.WatermarkGenerator<>() {
            long latest=Long.MIN_VALUE, lastSensor=System.nanoTime();
            boolean idle;
            public void onEvent(Tuple3<String,String,String> row,long ts,org.apache.flink.api.common.eventtime.WatermarkOutput out) {
                if(ts==Long.MIN_VALUE) return; // The camera source also emits control ticks while its sensor is idle.
                if (useCaptureClock && image) {
                    try { ts=cn.ship716.nav.fusion.FastLaneEnvelope.decode(KafkaSupport.JSON,row.f2).event().eventTimeUs()/1000; }
                    catch(java.io.IOException e){throw new IllegalArgumentException("Invalid live frame",e);}
                }
                latest=Math.max(latest,ts);lastSensor=System.nanoTime();
                if(idle){idle=false;out.markActive();}
            }
            public void onPeriodicEmit(org.apache.flink.api.common.eventtime.WatermarkOutput out) {
                if(System.nanoTime()-lastSensor>=java.util.concurrent.TimeUnit.SECONDS.toNanos(2)) {
                    if(!idle){out.markIdle();idle=true;}
                } else if(latest!=Long.MIN_VALUE) out.emitWatermark(new org.apache.flink.api.common.eventtime.Watermark(latest-201));
            }
        };
        return sensing
                .withTimestampAssigner((row, previous)-> {
                    try {
                        if(image) return cn.ship716.nav.fusion.FastLaneEnvelope.isEnvelope(row.f2)
                                ? (useCaptureClock && previous>0 ? previous : cn.ship716.nav.fusion.FastLaneEnvelope.decode(KafkaSupport.JSON,row.f2).event().eventTimeUs()/1000) : Long.MIN_VALUE;
                        int split=row.f2.indexOf(':');
                        if(split>=0) try(var parser=KafkaSupport.JSON.createParser(row.f2.substring(split+1))) {
                            while(parser.nextToken()!=null)
                                if(parser.currentToken()==com.fasterxml.jackson.core.JsonToken.FIELD_NAME && "eventTimeUs".equals(parser.currentName())) {
                                    parser.nextToken();return parser.getLongValue()/1000;
                                }
                        }
                        throw new IllegalArgumentException("Missing sensing timestamp");
                    } catch(java.io.IOException ex) { throw new IllegalArgumentException("Invalid sensor envelope",ex); }
                });
    }
    public static SingleOutputStreamOperator<Tuple2<String,String>> attach(StreamExecutionEnvironment env,
            JsonNode c, String fusionJson, RichMapFunction<Tuple3<String,String,String>,Tuple3<String,String,String>> detector)
            throws Exception {
        var fusion = FusionConfig.fromJson(fusionJson).validate();
        String bootstrap = c.required("bootstrapServers").asText(), scenario = c.required("scenarioId").asText(),
                run = c.required("runId").asText();
        if (!scenario.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}") || !run.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")) {
            throw new IllegalArgumentException("Invalid replay identity");
        }
        boolean bounded=c.path("bounded").asBoolean(true);
        int clips = c.path("expectedClips").asInt(0), parallelism=c.path("opticalParallelism").asInt(1);
        if (clips<0 || (bounded && clips==0) || parallelism<1)
            throw new IllegalArgumentException("Bounded replay requires expectedClips>0, and opticalParallelism must be positive");
        var offsets = new HashMap<String,Long>();
        if (c.has("replayImageOffset")) offsets.put(KafkaSupport.IMAGE,c.required("replayImageOffset").longValue());
        if (c.has("replayRadarOffset")) offsets.put(KafkaSupport.RADAR,c.required("replayRadarOffset").longValue());
        if (offsets.values().stream().anyMatch(o -> o<0)) throw new IllegalArgumentException("Negative replay offset");
        var timeouts = new ClusterNavigationJob.ReplayTimeouts(c.path("sourceIdleTimeoutMs").asLong(60000),
                c.path("clipFinishTimeoutMs").asLong(600000));
        String token = UUID.randomUUID().toString();
        var type = Types.<Tuple3<String,String,String>>TUPLE(Types.STRING,Types.STRING,Types.STRING);
        long maxLag=c.path("maxDetectionLagMs").asLong(0);
        if(maxLag<0)throw new IllegalArgumentException("Negative maxDetectionLagMs");
        boolean shed=!bounded && "live".equals(c.path("mediaMode").asText()) && maxLag>0;
        boolean adaptive=!bounded && "live".equals(c.path("mediaMode").asText()) && c.path("liveAdaptiveSampling").asBoolean(false);
        boolean split=adaptive && c.path("liveCoordinator").asBoolean(false);
        var images = env.fromSource(new ClusterNavigationJob.ReplaySource(bootstrap,scenario,run,token,bounded,
                clips,timeouts,offsets,ClusterNavigationJob.ReplayLane.IMAGE),timestamps(bounded,true,shed || adaptive),
                "Desktop ordered camera source", type).uid("fs-camera-source-v1").slotSharingGroup(split?"coordinator":"detector");
        var radar = env.fromSource(new ClusterNavigationJob.ReplaySource(bootstrap,scenario,run,token,bounded,
                clips,timeouts,offsets,ClusterNavigationJob.ReplayLane.RADAR,adaptive?new LiveBridge(c).maxLagMs:0),timestamps(bounded,false,false),
                "Desktop radar source", type).uid("fs-radar-source-v1").slotSharingGroup(split?"coordinator":"detector");
        var scans = AsyncDataStream.orderedWait(radar,new ClusterNavigationJob.RadarPreparation(fusion),
                60,TimeUnit.SECONDS,12).returns(type).uid("fs-radar-prep-v1").name("Prepare independent radar scans");
        org.apache.flink.streaming.api.datastream.DataStream<Tuple3<String,String,String>> fusionInput;
        if (split) {
            // Sequence and sample once, before distributing *only* real inferences.
            // Skipped frames, announcements and boundaries stay on the coordinator.
            var gate=images.keyBy(row -> Tuple2.of(row.f0,row.f1),Types.TUPLE(Types.STRING,Types.STRING))
                    .process(new CoordinatorSampling(c)).returns(Types.TUPLE(type,Types.PRIMITIVE_ARRAY(Types.BYTE)))
                    .uid("fs-live-coordinator-gate").name("Live sampling and pairing")
                    .setParallelism(1);
            var yolo=(parallelism>1 ? gate.rebalance() : gate).map(new LiveCameraTransfer(c,detector)).returns(type)
                    .uid("fs-live-arm-detector").name("In-process camera YOLO11n")
                    .setParallelism(parallelism).slotSharingGroup("detector");
            var feedback=yolo.map(new CoordinatorSampling.Feedback()).returns(type).uid("fs-live-sampling-feedback")
                    .name("Observe detector service cost").setParallelism(1);
            fusionInput=feedback.union(scans,gate.getSideOutput(CoordinatorSampling.DIRECT));
        } else if (adaptive) {
            var sampled=images.keyBy(row -> Tuple2.of(row.f0,row.f1), Types.TUPLE(Types.STRING,Types.STRING))
                    .process(new LiveAdaptiveFrameGate(c,detector)).returns(type)
                    .uid("fs-adaptive-live-yolo-v1").name("In-process camera YOLO11n (adaptive)")
                    .setMaxParallelism(128).setParallelism(parallelism).slotSharingGroup("detector");
            fusionInput=sampled.union(scans);
        } else {
        var route = images.process(new ClusterNavigationJob.DetectionInputRouter()).returns(type)
                .uid("fs-frame-router-v1");
        var mediaInputs="live".equals(c.path("mediaMode").asText())
                ? route.keyBy(row->row.f0+"|"+row.f1,Types.STRING).process(new LiveFramePair()).returns(type)
                       .name("Pair adjacent live camera frames").uid("fs-live-camera-pair-v1").slotSharingGroup("detector") : route;
        var admitted = shed ? AsyncDataStream.orderedWait(mediaInputs.rebalance(),
                new LiveCameraAdmission(detector,maxLag),120,TimeUnit.SECONDS,128).returns(type)
                : mediaInputs.rebalance().map(detector).returns(type);
        var detected = admitted.name("In-process camera YOLO11n")
                .uid("fs-desktop-yolo-v1").setParallelism(parallelism).slotSharingGroup("detector");
            fusionInput=detected.union(scans,route.getSideOutput(ClusterNavigationJob.DetectionInputRouter.DIRECT));
        }
        Long floor = c.has("runJournalStartOffset") ? c.required("runJournalStartOffset").longValue() : null;
        var bridge = new ClusterNavigationJob.ClusterBridge(bootstrap,scenario,run,token,c.path("reviewEnabled").asBoolean(true),
                fusion.slowQueueCapacity+fusion.slowConcurrency,floor);
        boolean liveAuthority=!bounded && "live".equals(c.path("mediaMode").asText());
        var authority=new FastLaneFusionFunction(fusion,null,false,bridge,true,true,bounded);
        if (split && parallelism>1) authority.useParallelDetections();
        if (liveAuthority) authority.useJournal(new KafkaCommitOutbox.Settings(bootstrap,scenario,run,floor,
                c.path("entityTopic").asText(null)));
        var fused=fusionInput
                .keyBy(row -> Tuple2.of(row.f0,row.f1),Types.<Tuple2<String,String>>TUPLE(Types.STRING,Types.STRING))
                .process(authority,
                        Types.<Tuple2<String,String>>TUPLE(Types.STRING,Types.STRING))
                .uid("fs-desktop-fusion-v1").setMaxParallelism(128).name("Desktop fast lane and revision authority")
                .slotSharingGroup("detector");
        // The run has one transactional writer. Parallel owners would fence one another.
        if (liveAuthority) fused.setParallelism(1);
        var journal=fused.process(new ClusterNavigationJob.ResultRouter())
                .name("Route desktop alerts and journals").uid("fs-desktop-results-v1").slotSharingGroup("detector");
        journal.getSideOutput(ClusterNavigationJob.ResultRouter.ALERTS)
                .sinkTo(new ClusterNavigationJob.OutputSink(bootstrap,scenario,run,null,ClusterNavigationJob.OutputLane.ALERT,null,null))
                .name("Desktop real-time collision alerts").uid("fs-desktop-alert-sink-v1").slotSharingGroup("detector").disableChaining();
        journal.sinkTo(new ClusterNavigationJob.OutputSink(bootstrap,scenario,run,null,liveAuthority
                        ? ClusterNavigationJob.OutputLane.LIVE_JOURNAL : ClusterNavigationJob.OutputLane.JOURNAL,
                        c.path("entityTopic").asText(null),floor))
                .name("Desktop authoritative journal and commit outbox").uid("fs-desktop-journal-sink-v1").slotSharingGroup("detector");
        return fused;
    }

    public static org.apache.flink.streaming.api.datastream.DataStream<String> review(
            org.apache.flink.agents.api.AgentsExecutionEnvironment agents,
            SingleOutputStreamOperator<Tuple2<String,String>> fused, JsonNode config, String fusionJson, String url) throws Exception {
        var fusion=FusionConfig.fromJson(fusionJson).validate();
        // Live multi-vessel recordings can produce review bursts. Watermarks
        // and feedback share this bounded queue with outstanding comparisons.
        // Give it its own task mailbox. The model's worker count stays fixed.
        boolean live=config.has("liveRecordings") && config.path("liveCoordinator").asBoolean(false);
        var reviewed=AsyncDataStream.unorderedWait(fused.getSideOutput(FastLaneFusionFunction.REVIEWS),
                new DesktopEvidenceIO(fusion,url,config),
                Math.max(7000,fusion.slowTimeoutMs+250),TimeUnit.MILLISECONDS,live?256:64)
                .returns(Types.TUPLE(Types.STRING,Types.STRING,Types.STRING)).setParallelism(1);
        if(live) reviewed.name("Live asynchronous visual review").disableChaining();
        var answers=agents.fromDataStream(reviewed,new org.apache.flink.api.java.functions.KeySelector<
                Tuple3<String,String,String>,Tuple2<String,String>>() {
            public Tuple2<String,String> getKey(Tuple3<String,String,String> row){return Tuple2.of(row.f0,row.f1);}
        }).apply(new cn.ship716.nav.agent.NavigationReviewAgent("")).toDataStream(Types.STRING);
        answers.map(body->Tuple2.of("fa_reviews",body),Types.TUPLE(Types.STRING,Types.STRING))
                .sinkTo(new ClusterNavigationJob.OutputSink(config.required("bootstrapServers").asText(),
                        config.required("scenarioId").asText(),config.required("runId").asText(),
                        null, ClusterNavigationJob.OutputLane.REVIEW,null,null)).name("Desktop review feedback");
        return answers;
    }

    private DesktopLaneHooks() {}
}


