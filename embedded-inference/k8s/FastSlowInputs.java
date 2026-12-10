package org.example.marine.embedded;

import cn.ship716.nav.cluster.DesktopLaneHooks;
import cn.ship716.nav.contract.CameraMotionEstimate;
import cn.ship716.nav.contract.DetectionBox;
import cn.ship716.nav.contract.DetectionResult;
import cn.ship716.nav.fusion.FastLaneEnvelope;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.ArrayList;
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

    static final class CameraMap extends RichMapFunction<Tuple3<String,String,String>,Tuple3<String,String,String>> {
        private final String config;
        private transient NativeSession session;
        private transient DesktopModelWork.Media media;
        private transient java.nio.file.Path liveRoot;
        CameraMap(String config){this.config=config;}
        @Override public void open(OpenContext ctx) throws Exception {
            var cfg=JSON.readTree(config);
            if ("live".equals(cfg.path("mediaMode").asText()))
                liveRoot=java.nio.file.Path.of(cfg.required("frames").asText()).resolve("live-media").toRealPath();
            else media = new DesktopModelWork.Media(cfg);
            session = new NativeSession("fastslow-camera",config);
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
            ObjectNode ref;
            if (liveRoot!=null) ref=liveRef(frame.frameRef(),frame.frameIndex(),frame.eventTimeUs());
            else ref=(ObjectNode)media.frame(frame.clipId(), frame.frameIndex(),frame.eventTimeUs(),frame.frameRef());
            DetectionResult detection;
            if(envelope.event().simulateDetectionTimeout()) {
                detection = new DetectionResult(frame.scenarioId(),frame.runId(),frame.eventTimeUs(),
                        frame.emittedAtUs(),java.util.List.of(),0,"timeout","embedded-onnx");
            } else {
                var request=JSON.createObjectNode();
                request.set("frame",ref);
                if(liveRoot==null && frame.frameIndex()>1) request.set("previous",media.byIndex(frame.clipId(),frame.frameIndex()-1));
                if(pair!=null && pair.has("previous")) {
                    var p=pair.required("previous");
                    request.set("previous",liveRef(p.required("path").asText(),p.required("frameIndex").asInt(),p.required("eventTimeUs").asLong()));
                }
                var result=JSON.readTree((String)session.call("infer",request.toString()));
                if(result.required("pid").asLong()!=ProcessHandle.current().pid()) throw new IllegalStateException("Detector PID differs");
                var boxes=new ArrayList<DetectionBox>();
                for(var b:result.required("boxes")) boxes.add(new DetectionBox(b.get(0).doubleValue(),b.get(1).doubleValue(),
                        b.get(2).doubleValue(),b.get(3).doubleValue(),b.get(4).doubleValue(),b.get(5).intValue(),b.get(6).textValue()));
                var m=result.path("motion");
                CameraMotionEstimate motion=m.isObject()?new CameraMotionEstimate(m.required("dx_px").asDouble(),m.required("dy_px").asDouble(),
                        m.required("confidence").asDouble(),m.required("inlier_fraction").asDouble(),m.required("residual_px").asDouble(),
                        m.required("image_width").asInt(),m.required("image_height").asInt(),m.required("previous_frame_index").asInt()):null;
                detection=new DetectionResult(frame.scenarioId(),frame.runId(),frame.eventTimeUs(),frame.emittedAtUs(),boxes,
                        result.required("inferenceMs").asDouble(),result.required("status").asText(),"embedded-onnx",null,motion);
            }
            return Tuple3.of(row.f0,row.f1,FastLaneEnvelope.encode(JSON,envelope.withDetection(detection)));
        }
        @Override public void close(){ if(session!=null)session.close(); }
    }

    private FastSlowInputs(){}
}



