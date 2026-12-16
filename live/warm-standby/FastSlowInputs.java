package org.example.marine.embedded;

import cn.ship716.nav.cluster.DesktopLaneHooks;
import cn.ship716.nav.cluster.LiveBridge;
import cn.ship716.nav.cluster.LiveMotionReference;
import cn.ship716.nav.contract.CameraMotionEstimate;
import cn.ship716.nav.contract.DetectionBox;
import cn.ship716.nav.contract.DetectionResult;
import cn.ship716.nav.fusion.FastLaneEnvelope;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.ArrayList;
import java.net.HttpURLConnection;
import java.net.URI;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public final class FastSlowInputs {
    private static final com.fasterxml.jackson.databind.ObjectMapper JSON = EmbeddedJob.JSON;

    static org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator<Tuple2<String,String>> desktop(StreamExecutionEnvironment env, JsonNode c, String fusion) throws Exception {
        ObjectNode cameraConfig=c.deepCopy();
        cameraConfig.put("cameraFusionVersion",EmbeddedJob.hash(EmbeddedJob.sorted(JSON.readTree(fusion)).toString()
                .getBytes(java.nio.charset.StandardCharsets.UTF_8)));
        String cfg = cameraConfig.toString();
        return DesktopLaneHooks.attach(env,c,fusion,new CameraMap(cfg));
    }

    static String legacyReport(String snapshot, String version, JsonNode photos) throws Exception {
        return ((ObjectNode)JSON.readTree(FusedReplayJob.request(snapshot,version,photos))).put("workType","REPORT").toString();
    }

    static final class CameraMap extends RichMapFunction<Tuple3<String,String,String>,Tuple3<String,String,String>>
            implements org.apache.flink.streaming.api.checkpoint.CheckpointedFunction {
        private final String config;
        private transient LiveMotionReference motionReference;
        @Override public void initializeState(org.apache.flink.runtime.state.FunctionInitializationContext context) throws Exception {
            var cfg = JSON.readTree(config);
            if (!cfg.path("bounded").asBoolean(true) && "live".equals(cfg.path("mediaMode").asText())
                    && cfg.path("liveAdaptiveSampling").asBoolean(false))
                motionReference = new LiveMotionReference(context);
        }
        @Override public void snapshotState(org.apache.flink.runtime.state.FunctionSnapshotContext context) throws Exception {
            if (motionReference != null) motionReference.snapshot();
        }
        private transient NativeSession session;
        private transient String residentLease;
        private transient java.lang.reflect.Method residentInfer, residentRelease;
        private transient boolean adaptive;
        private transient DesktopModelWork.Media media;
        private transient java.nio.file.Path liveRoot;
        private static final org.slf4j.Logger LOG=org.slf4j.LoggerFactory.getLogger(CameraMap.class);
        private transient String clockUrl,runId;
        private transient long clockBaseMs,clockBaseNs,admissionMs,lastFrame,lastAge;
        private transient boolean lastOk, draining;
        private transient org.apache.flink.metrics.Counter rejected,inferred,bridged;
        private transient LiveBridge bridge;
        private transient long lastMeasuredUs;
        private void calibrateClock() {
        clockBaseNs=System.nanoTime();clockBaseMs=System.currentTimeMillis();
        long best=Long.MAX_VALUE;
        for (int i=0;i<3;i++) {
            HttpURLConnection c=null;
            try {
                c=(HttpURLConnection)URI.create(clockUrl).toURL().openConnection();
                c.setConnectTimeout(700);c.setReadTimeout(700);
                long t=System.nanoTime();JsonNode data;
                try(var in=c.getInputStream()){data=JSON.readTree(in);}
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
        private transient boolean refreshAfterExpiry;
        private boolean expired(JsonNode pair) {
            if (!adaptive) return false;
            lastAge=nowMs()-pair.required("publishedAtMs").asLong();
            if (!bridge.expired(lastAge)) return false;
            refreshAfterExpiry=true;
            lastOk=false;
            draining=false;
            rejected.inc();
            return true;
        }

            CameraMap(String config){this.config=config;}
        @Override public void open(OpenContext ctx) throws Exception {
            var cfg=JSON.readTree(config);
            adaptive = !cfg.path("bounded").asBoolean(true) && "live".equals(cfg.path("mediaMode").asText()) && cfg.path("liveAdaptiveSampling").asBoolean(false);
            if ("live".equals(cfg.path("mediaMode").asText()))
                liveRoot=java.nio.file.Path.of(cfg.required("frames").asText()).resolve("live-media").toRealPath();
            else media = new DesktopModelWork.Media(cfg);
            if (adaptive) {
                clockUrl=cfg.required("desktopVisualUrl").asText()+"/health";runId=cfg.required("runId").asText();
                if(cfg.path("liveCoordinator").asBoolean(false)) {
                    admissionMs=cfg.path("liveDetectorAdmissionMs").asLong(140);
                    if(admissionMs<=0)throw new IllegalArgumentException("Invalid liveDetectorAdmissionMs");
                }
                calibrateClock();
                var g=getRuntimeContext().getMetricGroup();rejected=g.counter("liveFramesAgeRejected");inferred=g.counter("liveFramesInferred");
                bridge=new LiveBridge(cfg);
                bridged=g.counter("liveBridgeInferred");
                g.gauge("liveLastInferredFrame",()->lastFrame);g.gauge("liveLastInferenceAgeMs",()->lastAge);
            }
            if (adaptive) ((ObjectNode)cfg).put("moduleDir", liveModules(cfg).toString());
            if (motionReference != null)
                motionReference.open((ObjectNode)cfg,liveRoot,getRuntimeContext().getMetricGroup());
            if (admissionMs>0 && Boolean.getBoolean("lab716.warm.yolo")) {
                Class<?> pool=Class.forName("lab716.warm.DetectorPool",true,ClassLoader.getSystemClassLoader());
                residentInfer=pool.getMethod("infer",String.class,String.class);
                residentRelease=pool.getMethod("release",String.class);
                long started=System.nanoTime();
                residentLease=(String)pool.getMethod("acquire",String.class).invoke(null,cfg.toString());
                LOG.info("resident_yolo_acquire run={} pid={} ms={}",runId,ProcessHandle.current().pid(),(System.nanoTime()-started)/1000000.0);
            } else session = new NativeSession("fastslow-camera",cfg.toString());
        }
        // Localize the matching Python overlay from the submitted job on every standby.
        // Only the live camera imports this module directory.
        private java.nio.file.Path liveModules(JsonNode cfg) throws Exception {
            var modules=java.nio.file.Path.of(cfg.required("moduleDir").asText()).toAbsolutePath().normalize();
            var project=modules.getParent().toRealPath();
            if (!project.startsWith(java.nio.file.Path.of("/home/wyh"))) throw new IllegalArgumentException("Invalid project directory");
            byte[] camera;
            try (var in=CameraMap.class.getResourceAsStream("/live-adaptive/fastslow_camera.py")) {
                if (in==null) throw new java.io.FileNotFoundException("Packaged live camera module");
                camera=in.readAllBytes();
            }
            var directory=project.resolve("live-camera-"+EmbeddedJob.hash(camera));
            if (!java.nio.file.Files.exists(directory)) {
                var temp=java.nio.file.Files.createTempDirectory(project,".live-camera-");
                try {
                    try (var files=java.nio.file.Files.newDirectoryStream(modules,"*.py")) {
                        for (var file:files) if (!file.getFileName().toString().equals("fastslow_camera.py"))
                            java.nio.file.Files.createSymbolicLink(temp.resolve(file.getFileName()),file.toRealPath());
                    }
                    java.nio.file.Files.write(temp.resolve("fastslow_camera.py"),camera);
                    try {java.nio.file.Files.move(temp,directory,java.nio.file.StandardCopyOption.ATOMIC_MOVE);}
                    catch (java.io.IOException other) {if (!java.nio.file.Files.isDirectory(directory)) throw other;}
                } finally {
                    if (java.nio.file.Files.exists(temp)) {
                        try (var files=java.nio.file.Files.newDirectoryStream(temp)) {
                            for (var file:files) java.nio.file.Files.delete(file);
                        }
                        java.nio.file.Files.delete(temp);
                    }
                }
            }
            if (!java.util.Arrays.equals(camera,java.nio.file.Files.readAllBytes(directory.resolve("fastslow_camera.py"))))
                throw new java.io.IOException("Live camera module differs from submitted job");
            return directory;
        }
        private ObjectNode liveRef(String ref,int index,long time) throws Exception {
            var path=java.nio.file.Path.of(ref).toRealPath();
            String filename=path.getFileName().toString();
            if (!liveRoot.equals(path.getParent()) || !filename.matches("[a-f0-9]{64}[.]jpg"))
                throw new IllegalArgumentException("Invalid live frame reference");
            return JSON.createObjectNode().put("sha256",filename.substring(0,64)).put("path",path.toString())
                    .put("frameIndex",index).put("eventTimeUs",time);
        }
        @Override public Tuple3<String,String,String> map(Tuple3<String,String,String> row) throws Exception {
            var pair=liveRoot==null?null:JSON.readTree(row.f2);
            var envelope=FastLaneEnvelope.decode(JSON,pair==null?row.f2:pair.required("wire").textValue());
            var frame=envelope.event().frame();
            if(frame==null || envelope.detection()!=null) throw new IllegalArgumentException("Expected an undetected frame");
            if (expired(pair)) return LiveBridge.skipped(row,envelope);
            ObjectNode ref;
            if (liveRoot!=null) {
                try {
                    ref=liveRef(frame.frameRef(),frame.frameIndex(),frame.eventTimeUs());
                } catch (java.nio.file.NoSuchFileException missing) {
                    if(!adaptive)throw missing;
                    var unavailable=new DetectionResult(frame.scenarioId(),frame.runId(),frame.eventTimeUs(),
                            frame.emittedAtUs(),java.util.List.of(),0,"missing","live-sampled-onnx");
                    return Tuple3.of(row.f0,row.f1,FastLaneEnvelope.encode(JSON,envelope.withDetection(unavailable)));
                }
            }
            else ref=(ObjectNode)media.frame(frame.clipId(), frame.frameIndex(),frame.eventTimeUs(),frame.frameRef());
            DetectionResult detection;
            if(envelope.event().simulateDetectionTimeout()) {
                detection = new DetectionResult(frame.scenarioId(),frame.runId(),frame.eventTimeUs(),
                        frame.emittedAtUs(),java.util.List.of(),0,"timeout","embedded-onnx");
            } else {
                var request=JSON.createObjectNode();
                request.set("frame",ref);
                if(liveRoot==null && frame.frameIndex()>1) request.set("previous",media.byIndex(frame.clipId(),frame.frameIndex()-1));
                if(!adaptive && pair!=null && pair.has("previous")) {
                    var p=pair.required("previous");
                    request.set("previous",liveRef(p.required("path").asText(),p.required("frameIndex").asInt(),p.required("eventTimeUs").asLong()));
                }
                boolean anchor=adaptive && pair!=null && pair.path("liveBridge").asBoolean();
                if(admissionMs>0){
                    lastAge=nowMs()-pair.required("publishedAtMs").asLong();
                    boolean first=refreshAfterExpiry || pair.path("clipFirst").asBoolean() || pair.path("forceFresh").asBoolean();
                    if (first || lastAge<=admissionMs) draining=false;
                    anchor=first ? bridge.catchingUp(lastAge)
                            : lastAge>admissionMs && bridge.protect(anchor,draining,lastAge,lastMeasuredUs,frame.eventTimeUs());
                    if(lastAge>admissionMs && lastOk && !first && !anchor){
                        var skip=new DetectionResult(frame.scenarioId(),frame.runId(),frame.eventTimeUs(),frame.emittedAtUs(),
                                java.util.List.of(),0,"skipped","live-admission-coast");
                        rejected.inc();
                        return Tuple3.of(row.f0,row.f1,FastLaneEnvelope.encode(JSON,envelope.withDetection(skip)));
                    }
                }
                if(motionReference!=null)motionReference.pair(request,frame,pair.path("clipFirst").asBoolean());
                // Media lookup and motion preparation may have used up the remaining TTL.
                if (expired(pair)) return LiveBridge.skipped(row,envelope);
                refreshAfterExpiry=false;
                var result=JSON.readTree((String)(residentLease==null ? session.call("infer",request.toString()) : residentInfer.invoke(null,residentLease,request.toString())));
                if(admissionMs>0){lastOk="ok".equals(result.path("status").asText());lastFrame=frame.frameIndex();inferred.inc();
                    if(lastOk){
                        lastMeasuredUs=frame.eventTimeUs();
                        if(anchor){
                            draining=true;
                            bridged.inc();
                            if(bridged.getCount()==1) LOG.info("live_bridge_infer run={} frame={} ageMs={} intervalUs={}",runId,lastFrame,lastAge,bridge.intervalUs);
                        }
                    }
                    if(inferred.getCount()==1)LOG.info("live_first_arm_infer run={} frame={} ageMs={}",runId,lastFrame,lastAge);
                }
                if(result.required("pid").asLong()!=ProcessHandle.current().pid()) throw new IllegalStateException("Detector PID differs");
                var boxes=new ArrayList<DetectionBox>();
                for(var b:result.required("boxes")) boxes.add(new DetectionBox(b.get(0).doubleValue(),b.get(1).doubleValue(),
                        b.get(2).doubleValue(),b.get(3).doubleValue(),b.get(4).doubleValue(),b.get(5).intValue(),b.get(6).textValue()));
                var m=result.path("motion");
                CameraMotionEstimate motion=m.isObject()?new CameraMotionEstimate(m.required("dx_px").asDouble(),m.required("dy_px").asDouble(),
                        m.required("confidence").asDouble(),m.required("inlier_fraction").asDouble(),m.required("residual_px").asDouble(),
                        m.required("image_width").asInt(),m.required("image_height").asInt(),m.required("previous_frame_index").asInt()):null;
                if(motionReference!=null)motion=motionReference.finish(request,frame,result,motion);
                detection=new DetectionResult(frame.scenarioId(),frame.runId(),frame.eventTimeUs(),frame.emittedAtUs(),boxes,
                        result.required("inferenceMs").asDouble(),result.required("status").asText(),
                        anchor?"live-bridge-onnx":adaptive?"live-sampled-onnx":"embedded-onnx",null,motion);
            }
            return Tuple3.of(row.f0,row.f1,FastLaneEnvelope.encode(JSON,envelope.withDetection(detection)));
        }
        @Override public void close() throws Exception { if(residentLease!=null){residentRelease.invoke(null,residentLease);residentLease=null;} if(session!=null)session.close(); }
    }

    private FastSlowInputs(){}
}



