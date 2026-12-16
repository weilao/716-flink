package cn.ship716.nav.cluster;

import cn.ship716.nav.contract.*;
import cn.ship716.nav.replay.*;
import cn.ship716.nav.fusion.FastLaneEnvelope;
import cn.ship716.nav.fusion.FastLaneFusionFunction;
import cn.ship716.nav.fusion.ReviewBridge;
import com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.api.common.state.*;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.streaming.api.TimerService;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.nio.file.Files;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import java.util.List;
import java.util.Map;
import java.util.ArrayList;
import static cn.ship716.nav.cluster.KafkaSupport.JSON;

/** No Kafka broker required. Verify every restart position, especially split END markers. */
public final class LiveFeedCheck {
    private static List<NavInputEvent> sample(String clip) {
        return List.of(NavInputEvent.boundary(new ClipBoundaryEvent("s","r",clip,1,1,ClipBoundaryEvent.Phase.START)),
                NavInputEvent.image(new ImageFrameEvent("s","r",clip,2,2,"1.jpg",1),false),
                NavInputEvent.radar(new RadarSweepEvent("s","r",clip,3,3,List.of())),
                NavInputEvent.boundary(new ClipBoundaryEvent("s","r",clip,4,4,ClipBoundaryEvent.Phase.END)));
    }
    private static void check(boolean condition) {
        if (!condition) throw new AssertionError("incorrect publication position");
    }
    public static NavInputEvent wire(JsonNode config, Path clip, Path media, NavInputEvent event,
                                      long initial,long wall,long sequence,int index) throws Exception {
        var row = LiveBus.wire(config,clip,media,event,initial,wall,sequence,index,false);
        // Same wire-name conversion as ClusterNavigationJob.ReplayReader.
        if (row.at("/event/frame") instanceof com.fasterxml.jackson.databind.node.ObjectNode f && f.has("frame_ref"))
            f.set("frameRef",f.remove("frame_ref"));
        return JSON.treeToValue(row.get("event"),NavInputEvent.class);
    }
    public static void verifyIndex(JsonNode config,List<Path> clips,int expectedFrames,int expectedRadar) throws Exception {
        var plan=FeedContinuation.index(config,clips);
        int i=0,images=0,radars=0,frames=0;
        for (int k=0;k<plan.size();k++) {
            int ordinal=0;
            for (var row : plan.get(k).rows()) {
                var p=FeedContinuation.locate(plan,i++);
                check(p.pass()==0 && p.clip()==k && p.row()==row.index() && p.nextRow()==++ordinal
                        && p.frames()==frames+row.framesThrough() && p.radarEnd()==row.radarEnd()
                        && p.camera()==row.imageLane() && p.offset()==(p.camera()?images++:radars++));
            }
            frames+=plan.get(k).frames();
        }
        check(frames==expectedFrames && images==frames+2*clips.size() && radars==expectedRadar+clips.size());
        System.out.println("Validated "+i+" producer positions, camera="+images+", radar="+radars);
    }
    private static <T> T fixture(Class<T> type, java.lang.reflect.InvocationHandler handler) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(),new Class<?>[]{type},handler));
    }

    /** Run real camera reordering, checkpoint serialization and restore with in-memory Flink list state. */
    private static void restoreBetweenLanes(boolean cameraFirst) throws Exception {
        var state = new java.util.HashMap<String,List<?>>();
        var store = fixture(OperatorStateStore.class,(p,m,a)-> {
            var key=((ListStateDescriptor<?>)a[0]).getName();
            return fixture(ListState.class,(s,f,args)->switch(f.getName()) {
                case "get" -> state.getOrDefault(key,List.of());
                case "update" -> { state.put(key,List.copyOf((List<?>)args[0])); yield null; }
                default -> throw new UnsupportedOperationException(f.getName());
            });
        });
        var finished = new ArrayList<String>();
        var seen = new ArrayList<String>();
        var cfg = new FusionConfig();
        cfg.liveClipBoundaries = cfg.liveIdentityTracking = true;
        cfg.pairingWindowUs = 10_000;
        var collector = new Collector<Tuple2<String,String>>() {
            public void collect(Tuple2<String,String> row) {
                if (!row.f0.equals("tracks")) return;
                try {
                    var frame=JSON.readTree(row.f1);
                    seen.add(frame.required("clipId").asText()+":"+frame.required("radarSweepTimeUs").asLong());
                } catch (Exception e) { throw new AssertionError(e); }
            }
            public void close() {}
        };
        var before = new ArrayList<String>();
        var after = new ArrayList<String>();
        for(int i=0;i<2;i++) {
            String clip=i==0?"a":"b";
            long t=(i+1)*1_000_000L;
            var end=NavInputEvent.boundary(new ClipBoundaryEvent("s","r",clip,t+1,t+1,ClipBoundaryEvent.Phase.END));
            var cam=List.of(
                    FastLaneEnvelope.encode(JSON,new FastLaneEnvelope(3*i,NavInputEvent.boundary(
                            new ClipBoundaryEvent("s","r",clip,t-1,t-1,ClipBoundaryEvent.Phase.START)),null)),
                    FastLaneEnvelope.encode(JSON,new FastLaneEnvelope(3*i+1,
                            NavInputEvent.image(new ImageFrameEvent("s","r",clip,t,t,clip+".jpg",i+1),false),
                            new DetectionResult("s","r",t,t,List.of(),0,"ok","live-sampled-onnx"))),
                    FastLaneEnvelope.encode(JSON,new FastLaneEnvelope(3*i+2,end,null)));
            var radar=List.of(FastLaneFusionFunction.RADAR_ARRIVAL_PREFIX+JSON.writeValueAsString(
                            NavInputEvent.radar(new RadarSweepEvent("s","r",clip,t,t,List.of()))),
                    FastLaneFusionFunction.RADAR_END_PREFIX+JSON.writeValueAsString(end));
            (cameraFirst?before:after).addAll(cam);
            (cameraFirst?after:before).addAll(radar);
        }
        for (boolean restored : List.of(false,true)) {
            var bridge=fixture(ReviewBridge.class,(p,m,a)->switch(m.getName()) {
                case "clipFinished" -> { finished.add((String)a[2]); yield null; }
                case "outstandingSnapshot" -> java.util.Set.of();
                case "loadCommittedReceipts" -> List.of();
                case "reviewsEnabled","hasOutstanding","admit" -> false;
                default -> null;
            });
            var lane=new FastLaneFusionFunction(cfg,null,false,bridge,false,true,false);
            lane.initializeState(fixture(FunctionInitializationContext.class,(p,m,a)->switch(m.getName()) {
                case "getOperatorStateStore" -> store;
                case "isRestored" -> restored;
                default -> throw new UnsupportedOperationException(m.getName());
            }));
            lane.open(null);
            var ctx=lane.new Context() {
                public Long timestamp(){return null;}
                public TimerService timerService(){throw new UnsupportedOperationException();}
                public Tuple2<String,String> getCurrentKey(){return Tuple2.of("s","r");}
                public <X> void output(OutputTag<X> tag,X value){throw new AssertionError(tag);}
            };
            try {
                for(var wire:restored?after:before) lane.processElement(Tuple3.of("s","r",wire),ctx,collector);
                if (!restored) {
                    check(finished.isEmpty());
                    lane.snapshotState(null);
                }
            } finally {lane.close();}
        }
        if(!finished.equals(List.of("a","b")) || !seen.equals(List.of("a:1000000","b:2000000")))
            throw new AssertionError("unpaired or duplicated clip after restore "+cameraFirst+" "+finished+" "+seen);
    }
    private static void playbackClock() {
        for(long step:List.of(41_666_667L,20_833_333L)) {
            var clock=new LiveBus.Cadence();
            check(clock.deadline(0)==0);
            long late=step*4;
            clock.sent(0,late);
            long previous=late;
            for(int i=1;i<=12;i++) {
                long due=step*i;
                long target=clock.deadline(due);
                check(target>=due && target-previous>=step/2);
                if(i>=8) check(target==due);
                clock.sent(due,target);
                previous=target;
            }
        }
    }
    @SuppressWarnings("unchecked")
    private static void asyncSend() throws Exception {
        var writes=new ArrayList<CompletableFuture<RecordMetadata>>();
        Producer<String,String> producer=fixture(Producer.class,(p,m,args)->{
            if(!m.getName().equals("send"))throw new AssertionError();
            var result=new CompletableFuture<RecordMetadata>();
            writes.add(result);
            return result;
        });
        var sender=new LiveBus.OrderedSender(producer);
        var image=new ProducerRecord<>("camera","key","frame");
        var radar=new ProducerRecord<>("radar","key","scan");
        sender.publish(image,System.nanoTime());
        sender.publish(image,System.nanoTime());
        check(writes.size()==2);
        writes.get(0).complete(null);
        writes.get(1).completeExceptionally(new java.io.IOException("rejected"));
        try {
            sender.publish(radar,System.nanoTime());
            throw new AssertionError("sent radar past a failed frame");
        } catch(ExecutionException e) { check(writes.size()==2); }
        sender=new LiveBus.OrderedSender(producer);
        sender.publish(radar,System.nanoTime());
        writes.get(2).completeExceptionally(new java.io.IOException("tail failure"));
        try { sender.drain(); throw new AssertionError("ignored failed final acknowledgement"); }
        catch(ExecutionException expected) { check(writes.size()==3); }
    }
    private static void cachedReferences() throws Exception {
        Path clip=Files.createTempDirectory("live-feed-check").toRealPath();
        Path images=Files.createDirectory(clip.resolve("img1"));
        Path media=Files.createDirectory(clip.resolve("live-media"));
        Path original=Files.writeString(images.resolve("1.jpg"),"test-frame");
        var events=sample("a");
        var cfg=JSON.createObjectNode().put("liveClip","clip030");
        var recording=LiveBus.prepare(clip,media,events);
        var ev=events.get(1);
        Path ref=recording.references().get("1.jpg");
        check(Files.isSameFile(original,ref));
        var expected=LiveBus.wire(cfg,clip,media,ev,1,100,1,1,false);
        Files.delete(original);
        check(expected.equals(LiveBus.wire(cfg,ev,1,100,1,1,ref)));
        Files.delete(ref);
        Files.delete(images);
        Files.delete(media);
        Files.delete(clip);
    }
    private static void catalogPaths() throws Exception {
        Path base=Files.createTempDirectory("live-catalog-check").toRealPath();
        var cfg=JSON.createObjectNode().put("liveDataset",base.toString()).put("liveClip","section08")
                .put("liveClipBoundaries",true).put("liveFrameCount",3);
        var rows=cfg.putArray("liveRecordings");
        var expected=new ArrayList<Path>();
        try {
            // clip030 is in an existing shared directory. Its lexical position is not its playback position.
            for(String name:List.of("usvtrack/section08/11_clip029","clip030/12_clip030","usvtrack/section08/13_clip031")){
                var path=base.resolve(name);
                Files.createDirectories(path.resolve("img1"));
                Files.createDirectory(path.resolve("radar"));
                rows.addObject().put("directory",name).put("frames",1);
                expected.add(path);
            }
            check(LiveBus.recordingPaths(cfg).equals(expected) && LiveBus.splitClips(cfg));
            for(String bad:List.of("../clip030/12_clip030",expected.get(0).toString(),"clip030/12_clip030")){
                var broken=cfg.deepCopy();
                ((com.fasterxml.jackson.databind.node.ObjectNode)broken.get("liveRecordings").get(0)).put("directory",bad);
                try{LiveBus.recordingPaths(broken);throw new AssertionError("invalid path accepted");}
                catch(IllegalArgumentException ok){}
            }
            rows.remove(2);rows.remove(0);
            try{LiveBus.recordingPaths(cfg);throw new AssertionError("wrong boundary accepted");}
            catch(IllegalArgumentException ok){}
            cfg.put("liveClipBoundaries",false).put("liveClip","clip030");
            try{LiveBus.recordingPaths(cfg);throw new AssertionError("wrong count accepted");}
            catch(IllegalArgumentException ok){}
            cfg.put("liveFrameCount",1);
            check(LiveBus.recordingPaths(cfg).equals(List.of(expected.get(1))) && !LiveBus.splitClips(cfg));
            cfg.remove("liveRecordings");
            cfg.put("liveDataset",base.resolve("clip030").toString());
            check(LiveBus.recordingPaths(cfg).equals(List.of(expected.get(1))));
        } finally {
            try(var files=Files.walk(base)){
                for(var p:files.sorted(java.util.Comparator.reverseOrder()).toList())Files.delete(p);
            }
        }
    }
    private static void remoteImages() throws Exception {
        Path root=Files.createTempDirectory("camera-delivery").toRealPath();
        Path source=Files.createDirectory(root.resolve("publisher"));
        Path target=Files.createDirectory(root.resolve("detector"));
        byte[] jpeg=new byte[]{1,2,3,4,5};
        var name=LiveCameraTransfer.name(jpeg);
        Path src=Files.write(source.resolve(name),jpeg), dst=target.resolve(name);
        var packet=LiveCameraTransfer.read(source,src.toString());
        check(java.util.Arrays.equals(packet,jpeg));
        try{LiveCameraTransfer.read(target,src.toString());throw new AssertionError("path escape");}
        catch(java.io.IOException expected){}
        try(var images=new LiveCameraTransfer.Images()){
            try{images.stage(target,dst.toString(),new byte[]{5,4,3,2,1});throw new AssertionError("wrong digest");}
            catch(java.io.IOException expected){check(Files.notExists(dst));}
            images.stage(target,dst.toString(),packet);
            check(java.util.Arrays.equals(Files.readAllBytes(dst),jpeg));
            images.stage(target,dst.toString(),packet);
            throw new java.io.IOException("fixture inference failure");
        }catch(java.io.IOException expected){check("fixture inference failure".equals(expected.getMessage()));}
        check(Files.notExists(dst));
        Files.write(dst,packet);
        try(var images=new LiveCameraTransfer.Images()){images.stage(target,dst.toString(),packet);}
        check(Files.exists(dst));
        Files.delete(dst);Files.delete(src);Files.delete(source);Files.delete(target);Files.delete(root);
    }
    public static void main(String[] args) throws Exception {
        remoteImages();
        catalogPaths();
        playbackClock();
        asyncSend();
        cachedReferences();
        restoreBetweenLanes(true);
        restoreBetweenLanes(false);
        var a=FeedContinuation.plan(sample("a"),true,true);
        var b=FeedContinuation.plan(sample("b"),true,false);
        var index=List.of(a,b);
        for(int i=0;i<10;i++) {
            var p=FeedContinuation.locate(index,i);
            check(p.clip()==i/5 && p.radarEnd()==(i%5==3) && p.frames()==i/5+(i%5>0?1:0));
            check(p.offset()==new int[]{0,1,0,1,2,3,4,2,3,5}[i]);
        }
        var old=List.of(FeedContinuation.plan(sample("a"),false,true),
                FeedContinuation.plan(sample("b"),false,false));
        check(FeedContinuation.locate(old,5).row()==1 && FeedContinuation.locate(old,5).offset()==3);
        var payload=JSON.createObjectNode().put("kind","WORK").put("id","key");
        var body=payload.putObject("body").put("workType","VISUAL").put("prompt","hidden");
        body.putArray("imageJpegs").add("hidden");
        body.putObject("evidence").putObject("live_review").put("reason","vision_only")
                .put("trigger_frame",142).put("frame_ref","hidden");
        var light=LiveBus.workView(payload);
        check(light.at("/review/trigger_frame").asInt()==142 && !light.toString().contains("hidden"));
        System.out.println("LiveFeedCheck passed");
    }
}
