package org.example.marine.embedded;

import cn.ship716.nav.contract.*;
import cn.ship716.nav.replay.*;
import cn.ship716.nav.fusion.*;
import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.lang.reflect.Proxy;
import java.nio.file.*;
import java.util.*;
import org.apache.flink.api.common.state.*;
import org.apache.flink.api.java.tuple.*;
import org.apache.flink.runtime.state.*;
import org.apache.flink.streaming.api.TimerService;
import org.apache.flink.util.*;

/** Offline contract harness. Real ordered Kafka envelope formats and the production fusion/client projection. */
public final class DesktopCorridorCheck {
    static final ObjectMapper JSON=new ObjectMapper();
    static final String SCENARIO="usvtrack",RUN="section06-ordered-1";
    static final class Lane implements AutoCloseable {
        private final FastLaneFusionFunction fn;
        private final FastLaneFusionFunction.Context context;
        private final Collector<Tuple2<String,String>> out;
        private final FrameJournalCodec.Decoder decoder=new FrameJournalCodec.Decoder(JSON);
        Lane(String mode,Map<String,List<?>> state,boolean restoring,java.util.function.BiConsumer<String,JsonNode> output)throws Exception{
            // The original HTTP detector is created by its open() but receives no requests:
            // this comparison starts at measured detection results, after real detector parity.
            var cfg=new FusionConfig().validate();
            fn=new FastLaneFusionFunction(cfg,mode.equals("original")?"http://127.0.0.1:1":null,false,null,true,true,true);
            var store=(OperatorStateStore)Proxy.newProxyInstance(getClass().getClassLoader(),new Class[]{OperatorStateStore.class},(p,m,a)->{
                String key=((ListStateDescriptor<?>)a[0]).getName();
                return Proxy.newProxyInstance(getClass().getClassLoader(),new Class[]{ListState.class},(q,n,b)->switch(n.getName()){
                    case "get" -> state.getOrDefault(key,List.of());
                    case "update" -> {state.put(key,List.copyOf((List<?>)b[0]));yield null;}
                    default -> throw new UnsupportedOperationException(n.getName());
                });
            });
            fn.initializeState((FunctionInitializationContext)Proxy.newProxyInstance(getClass().getClassLoader(),
                    new Class[]{FunctionInitializationContext.class},(p,m,a)->switch(m.getName()){
                        case "getOperatorStateStore" -> store;
                        case "isRestored" -> restoring;
                        default -> throw new UnsupportedOperationException(m.getName());
                    }));
            fn.open(null);
            context=fn.new Context(){
                public Long timestamp(){return null;}
                public TimerService timerService(){throw new UnsupportedOperationException();}
                public Tuple2<String,String> getCurrentKey(){return Tuple2.of(SCENARIO,RUN);}
                public <X> void output(OutputTag<X> tag,X value){throw new AssertionError("unexpected review "+tag);}
            };
            out=new Collector<>(){
                public void collect(Tuple2<String,String> r){
                    try{
                        boolean packed=r.f0.equals(FrameJournalCodec.STREAM);
                        ObjectNode body=(ObjectNode)JSON.readTree(packed?decoder.unpack(r.f1).journal():r.f1);
                        body.remove("alert_timing");
                        output.accept(packed?"tracks":r.f0,body);
                    }catch(Exception e){throw new IllegalStateException(e);}
                }
                public void close(){}
            };
        }
        void send(String input)throws Exception{fn.processElement(Tuple3.of(SCENARIO,RUN,input),context,out);}
        void snapshot()throws Exception{fn.snapshotState(null);}
        public void close()throws Exception{fn.close();}
    }
    static DetectionResult detection(NavInputEvent e,JsonNode row,boolean missing){
        var boxes=new ArrayList<DetectionBox>();
        for(var b:row.required("boxes"))boxes.add(new DetectionBox(b.get(0).doubleValue(),b.get(1).doubleValue(),b.get(2).doubleValue(),
                b.get(3).doubleValue(),b.get(4).doubleValue(),b.get(5).intValue(),b.get(6).textValue()));
        var m=row.required("motion");
        var motion=m.isObject()?new CameraMotionEstimate(m.required("dx_px").asDouble(),m.required("dy_px").asDouble(),
                m.required("confidence").asDouble(),m.required("inlier_fraction").asDouble(),m.required("residual_px").asDouble(),
                m.required("image_width").asInt(),m.required("image_height").asInt(),m.required("previous_frame_index").asInt()):null;
        return new DetectionResult(SCENARIO,RUN,e.eventTimeUs(),e.emittedAtUs(),missing?List.of():boxes,0,
                missing?"missing":"ok","fixed-measured-detection",null,missing?null:motion);
    }
    public static void main(String[] args)throws Exception{
        Path data=Path.of(args[0]),evidence=Path.of(args[1]); String mode=args[2];
        boolean reordered=mode.equals("reordered"),missing=mode.equals("missing");
        var frames=JSON.readTree(Files.readAllBytes(evidence.resolve("section06-frames.json")));
        var detections=new HashMap<String,JsonNode>();
        for(String row:Files.readAllLines(evidence.resolve("section06-detections.jsonl"))){
            var v=JSON.readTree(row);
            detections.put(v.required("clipId").asText()+"/"+v.required("frameIndex").intValue(),v);
        }
        var config=JSON.createObjectNode().put("frameManifest",evidence.resolve("section06-frames.json").toString())
                .put("frames",data.toString()).put("photoDirectory",evidence.toString()).put("reportEveryFrames",100)
                .put("cameraFusionVersion",EmbeddedJob.hash("{}".getBytes(java.nio.charset.StandardCharsets.UTF_8)))
                .put("cameraDetectorSha256",JSON.readTree(Files.readAllBytes(evidence.resolve("clip083-detector-parity.json"))).required("modelSha256").asText());
        var reports=new DesktopModelWork.Reports(config.toString(),"offline-frozen-observation/1"); reports.open(null);
        var indices=new LinkedHashMap<String,List<Integer>>();
        var streams=new TreeMap<String,Integer>(); var ids=new ArrayList<String>();
        var keys=frames.required("clips").fieldNames();
        int pairs=0,sweeps=0,swappedEnds=0,empty=0; long seq=0;boolean restored=false;
        var state=new HashMap<String,List<?>>();
        Path archive=evidence.resolve("section06-"+mode+".jsonl.gz");
        try(var writer=new java.io.BufferedWriter(new java.io.OutputStreamWriter(new java.util.zip.GZIPOutputStream(
                Files.newOutputStream(archive)),java.nio.charset.StandardCharsets.UTF_8))){
            java.util.function.BiConsumer<String,JsonNode> publish=(type,body)->{
                streams.merge(type,1,Integer::sum);
                try{
                    var envelope=JSON.createObjectNode().put("stream",type).set("payload",body).toString();
                    writer.write(envelope); writer.newLine();
                    if(type.equals("tracks")){
                        String clip=body.required("clipId").asText();
                        indices.computeIfAbsent(clip,k->new ArrayList<>()).add(body.required("frameIndex").intValue());
                        reports.flatMap(envelope,new Collector<>(){
                            public void collect(String r){try{ids.add(JSON.readTree(r).required("requestId").asText());}
                                catch(Exception ex){throw new IllegalStateException(ex);}}
                            public void close(){}
                        });
                    }
                }catch(Exception ex){throw new IllegalStateException(ex);}
            };
            Lane lane=new Lane(mode,state,false,publish);
            try{
                while(keys.hasNext()){
                    String clip=keys.next();
                    JsonNode refs=frames.required("clips").required(clip);
                    Path dir=data.resolve(refs.required("1").required("path").asText()).getParent().getParent();
                    var events=new UsvTrackClipReader().read(dir,null,SCENARIO,RUN,FaultInjectionConfig.none());
                    String held=null;
                    for(var event:events){
                        var f=event.frame(); boolean end=event.boundary()!=null && event.boundary().phase()==ClipBoundaryEvent.Phase.END;
                        if(f==null && held!=null){lane.send(held);held=null;}
                        if(event.sweep()!=null){
                            sweeps++;
                            lane.send(FastLaneFusionFunction.RADAR_ORDERED_ARRIVAL_PREFIX+JSON.writeValueAsString(event));continue;
                        }
                        var det=f==null?null:detection(event,detections.get(clip+"/"+f.frameIndex()),missing&&f.frameIndex()==2);
                        if(det!=null && det.boxes().isEmpty())empty++;
                        String message=FastLaneEnvelope.encode(JSON,new FastLaneEnvelope(seq++,event,det,true,true));
                        if(end){
                            String e=FastLaneFusionFunction.RADAR_END_PREFIX+JSON.writeValueAsString(event);
                            if(reordered){lane.send(message);lane.send(e);lane.send(e);swappedEnds++;}
                            else{lane.send(e);lane.send(message);}
                        }else if(reordered && f!=null){
                            if(held==null){held=message;continue;}
                            lane.send(message);lane.send(message);
                            if(!restored && clip.equals("02_clip083") && f.frameIndex()>30){
                                lane.snapshot(); lane.close();lane=new Lane(mode,state,true,publish);restored=true;
                            }
                            lane.send(held);held=null;pairs++;
                        }else{lane.send(message);}
                    }
                    var published=indices.get(clip);
                    if(published==null||published.size()!=refs.size())throw new AssertionError("frames "+clip+": "+
                            (published==null?null:published.size())+"/"+refs.size());
                    for(int i=0;i<published.size();i++)if(published.get(i)!=i+1)throw new AssertionError("frame order");
                }
            }finally{lane.close();}
        }
        if(reordered&&(!restored||pairs==0||swappedEnds!=4))throw new AssertionError("unexercised recovery");
        if(ids.size()!=frames.required("expectedReportFrames").size()||new HashSet<>(ids).size()!=ids.size())
            throw new AssertionError("report ids");
        var out=JSON.createObjectNode().put("mode",mode).put("fusionClassSource",FastLaneFusionFunction.class.getProtectionDomain().getCodeSource().getLocation().toString())
                .put("radarSweeps",sweeps).put("emptyDetectionFrames",empty).put("reorderedDuplicatePairs",pairs)
                .put("imageEndBeforeRadarEnd",swappedEnds).put("restoredWithFrameGap",restored);
        out.set("streams",JSON.valueToTree(streams));out.set("reportIds",JSON.valueToTree(ids));
        Files.writeString(evidence.resolve("section06-"+mode+"-summary.json"),out.toPrettyString());
        System.out.println(mode+" "+streams);
    }
}
