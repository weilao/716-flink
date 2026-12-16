package cn.ship716.nav.fusion;

import cn.ship716.nav.cluster.LiveFeedCheck;
import cn.ship716.nav.contract.*;
import cn.ship716.nav.replay.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.*;
import java.util.*;

/** Local, ordered source replay. Use the same detector cache for both versions.
 * No ground-truth labels, generated replies or simulated identity votes. */
public final class LiveSectionReplay implements FusionEngine.Outputs {
    private static final ObjectMapper JSON=new ObjectMapper();
    private final Map<Integer,FrameTracks> frames=new TreeMap<>();
    private final List<AnomalyEvent> events=new ArrayList<>();

    public static void main(String[] args) throws Exception {
        new LiveSectionReplay().run(Path.of(args[0]),Path.of(args[1]),args[2],Integer.parseInt(args[3]));
    }
    private void run(Path data,Path folder,String variant,int stride) throws Exception {
        folder=folder.toRealPath();
        boolean updated=variant.equals("updated");
        boolean single=Files.isDirectory(data.resolve("img1"));
        boolean split=updated && !single;
        var cfg=JSON.createObjectNode().put("mediaMode","live").put("bounded",false)
                .put("liveClip",single?"clip030":"section06").put("liveClipBoundaries",split)
                .put("scenarioId","local").put("runId",variant).put("frames",folder.toString());
        var method=org.example.marine.embedded.FastSlowEmbeddedJob.class.getDeclaredMethod("liveFusion",JsonNode.class,String.class);
        method.setAccessible(true);
        var fusion=FusionConfig.fromJson((String)method.invoke(null,cfg,"{}")).validate();
        var lane=updated?new FastLaneFusionFunction(fusion,null,false):null;
        var inspections=new ArrayList<String>();
        var relinks=new ArrayList<String>();
        var waiting=new ArrayList<FastLaneFusionFunction.Pending>();
        int checked=0;
        var media=Files.createDirectories(folder.resolve("live-media"));
        List<Path> clips;
        if(single)clips=List.of(data);
        else try(var stream=Files.list(data)){clips=stream.filter(p->Files.isDirectory(p.resolve("img1"))).sorted().toList();}
        if(split) LiveFeedCheck.verifyIndex(cfg,clips,943,564);
        var reader=new UsvTrackClipReader();
        FusionEngine engine=null;
        long wall=1_800_000_000_000_000L,sequence=0,previous=0;
        int index=0,radar=0,starts=0,ends=0;
        // Stride zero replays the actual admission pattern captured at the gateway.
        Set<Integer> measuredFrames=new TreeSet<>();
        if(stride==0) for(String value:Files.readAllLines(folder.resolve("measured.txt")))
            measuredFrames.add(Integer.parseInt(value));
        var motion=JSON.readTree(Files.readAllBytes(folder.resolve("motion-s"+stride+".json")));
        Set<Integer> accepted=new HashSet<>();
        for(var clip:clips) {
            var rows=Files.readAllLines(folder.resolve(clip.getFileName()+".yolo.jsonl"));
            var input=reader.read(clip,null,"local",variant,FaultInjectionConfig.none(),ClipSlices.parse(null));
            long initial=input.get(0).emittedAtUs(),lastUs=initial;
            int i=0,lastMeasured=-1;
            long lastMeasuredUs=0;
            for(var raw:input) {
                if (!split && raw.boundary()!=null && sequence!=0)continue;
                if(raw.frame()!=null)index++;
                var event=LiveFeedCheck.wire(cfg,clip,media,raw,initial,wall,sequence++,index);
                if(split && !raw.clipId().equals(event.clipId()))throw new AssertionError("clip ID lost");
                long time=event.eventTimeUs(), arrival=event.emittedAtUs();
                lastUs=raw.emittedAtUs();
                if(event.boundary()!=null) {
                    if(event.boundary().phase()==ClipBoundaryEvent.Phase.START) {
                        engine=engine==null ? new FusionEngine(fusion,"local",variant,event.clipId(),time,false)
                                : engine.nextClip(event.clipId(),time);
                        starts++;
                    } else {engine.finish(arrival,arrival,this);ends++;waiting.clear();checked=events.size();}
                    continue;
                }
                DetectionResult result=null;
                if(event.frame()!=null) {
                    if(time<=previous)throw new AssertionError("camera clock went backwards");
                    previous=time;
                    var frame=event.frame();
                    var dto=JSON.readTree(rows.get(i++));
                    var dest=Path.of(frame.frameRef());
                    if(!dest.getFileName().toString().equals(dto.required("digest").asText()+".jpg")
                            || dto.required("frame").asInt()!=i || frame.frameIndex()!=index)
                        throw new AssertionError("wrong detector input "+index);
                    boolean measured=stride==0 ? measuredFrames.contains(index) : i==1||index%stride==0;
                    var boxes=new ArrayList<DetectionBox>();
                    if(measured) {
                        if(!Files.exists(dest))Files.copy(clip.resolve("img1").resolve(
                                Path.of(raw.frame().frameRef()).getFileName()),dest);
                        for(var b:dto.required("boxes"))boxes.add(new DetectionBox(b.get(0).asDouble(),b.get(1).asDouble(),
                                b.get(2).asDouble(),b.get(3).asDouble(),b.get(4).asDouble(),0,"boat"));
                    }
                    result=new DetectionResult("local",variant,time,arrival,boxes,0,measured?"ok":"skipped",
                            measured?"live-sampled-onnx":"live-coast");
                    if(measured) {
                        var m=motion.path(Integer.toString(index));
                        if(lastMeasured>0 && time-lastMeasuredUs<=500_000) {
                            if(m.required("previous_frame_index").asInt()!=lastMeasured)
                                throw new AssertionError("wrong camera reference at "+index);
                            var estimate=new CameraMotionEstimate(m.required("dx_px").asDouble(),m.required("dy_px").asDouble(),
                                    m.required("confidence").asDouble(),m.required("inlier_fraction").asDouble(),
                                    m.required("residual_px").asDouble(),m.required("image_width").asInt(),
                                    m.required("image_height").asInt(),lastMeasured);
                            if(estimate.usable() && estimate.confidence()>=.35 && estimate.inlierFraction()>=.35
                                    && estimate.residualPx()<=12) {
                                result=result.withCameraMotion(estimate);
                                accepted.add(index);
                            }
                        } else if(!m.isMissingNode())throw new AssertionError("unexpected camera reference at "+index);
                        lastMeasured=index;
                        lastMeasuredUs=time;
                    }
                } else radar++;
                engine.accept(event,result,arrival,this,true,event.frame()!=null);
                while (updated && checked<events.size()) {
                    var a=events.get(checked++);
                    if(a.type()==AnomalyEvent.Type.OCCLUSION_RELINK) {
                        waiting.add(new FastLaneFusionFunction.Pending(a,"s"+stride+"-relink-"+checked,
                                FastLaneFusionFunction.firstRelinkDeadline(engine,a,fusion.reviewWaitUs),
                                0,null,engine.relinkEvidenceGeneration(a.targetId())));
                        continue;
                    }
                    if (!a.detail().startsWith("live_visual_"))continue;
                    var item=new FastLaneFusionFunction.Pending(a,"s"+stride+"-inspection-"+checked,
                            a.eventTimeUs()+fusion.reviewWaitUs,0,null,0);
                    var req=lane.request(item,engine,false);
                    if(req.history().stream().noneMatch(e->e.track().eventTimeUs()==a.eventTimeUs())
                            || req.history().stream().anyMatch(e->!a.clipId().equals(e.track().clipId())
                                    || !a.targetId().equals(e.track().targetId())))
                        throw new AssertionError("missing or mixed inspection evidence at "+index);
                    inspections.add(JSON.writeValueAsString(req));
                }
                // Freeze only eligible, same-generation samples. This is an evidence
                // test, with no replies fed back into the tracking measurements.
                if(updated && event.frame()!=null) for(var it=waiting.iterator();it.hasNext();) {
                    var pending=it.next();
                    var a=pending.anomaly();
                    var target=a.targetId();
                    long now=engine.latestFrameTimeUs();
                    if(now>=pending.expiresAtUs() || engine.hypothesisCommitted(target)
                            || pending.evidenceGeneration()!=engine.relinkEvidenceGeneration(target)) {
                        it.remove(); continue;
                    }
                    var subject=engine.relinkTrackSnapshot(target);
                    if(subject==null || subject.lastVisionUs()==null || subject.lastVisionUs()-a.eventTimeUs()<100_000)
                        continue;
                    var sample=lane.request(pending,engine,false);
                    var bundle=sample.evidenceBundle();
                    boolean ready=bundle.hypothesis()!=null && FastLaneFusionFunction.relationalCropsReady(
                            bundle,engine.imageWidth(),engine.imageHeight());
                    if(ready || now-a.eventTimeUs()>=1_000_000)it.remove();
                    if(!ready)continue;
                    if(!a.clipId().equals(subject.clipId()))throw new AssertionError("cross-clip subject");
                    if(sample.history().stream().anyMatch(e -> e.bbox()!=null
                            && !Objects.equals(e.track().lastVisionUs(),e.track().eventTimeUs())))
                        throw new AssertionError("coast used as a measured crop");
                    relinks.add(JSON.writeValueAsString(new ReviewInput(pending.id(),pending.attempt(),a,
                            pending.expiresAtUs(),sample.candidateVersions(),sample.history(),sample.rawRadar(),
                            sample.expectedEntityVersions(),subject,bundle,engine.previousLocalMiss(bundle))));
                }
            }
            if(i!=rows.size())throw new AssertionError("detector coverage");
            wall+=lastUs-initial+41_667;
        }
        if(!split)engine.finish(wall,wall,this);
        if((single ? frames.size()!=1517 || radar<=0 : frames.size()!=943 || radar!=564)
                || split && (starts!=4||ends!=4))throw new AssertionError("source counts");
        String prefix=variant+"-s"+stride;
        if(updated) {
            if(inspections.isEmpty())throw new AssertionError("no vessel inspections");
            Files.write(folder.resolve(prefix+"-inspections.jsonl"),inspections);
            Files.write(folder.resolve(prefix+"-relinks.jsonl"),relinks);
            System.out.println("Ready evidence inspections="+inspections.size()+" relinks="+relinks.size());
        }
        try(var out=Files.newBufferedWriter(folder.resolve(prefix+".jsonl"))) {
            for(var f:frames.values()){
                var row=JSON.createObjectNode().put("frame",f.frameIndex()).put("clip",f.clipId())
                        .put("time",f.eventTimeUs()).put("measured","ok".equals(f.detectionStatus()))
                        .put("paired",f.radarSweepTimeUs()!=null).put("motion",accepted.contains(f.frameIndex()));
                var objects=row.putArray("objects");
                for(var obs:f.tracks()) {
                    var s=obs.snapshot();
                    var b=s.measuredBox()!=null?s.measuredBox():s.predictedBox();
                    var t=obs.track();
                    if(split && !t.targetId().startsWith(f.clipId()+"/"))throw new AssertionError("cross-clip track");
                    var item=objects.addObject().put("measured",s.measuredBox()!=null).put("track",t.targetId())
                            .put("entity",t.canonicalEntityId()).put("number",t.operatorNumber())
                            .put("phase",t.trackPhase().name()).put("missed",t.missedFrames());
                    if(b!=null) {
                        var box=b.box();
                        item.set("box",JSON.valueToTree(List.of(box.x1(),box.y1(),box.x2(),box.y2())));
                    }
                }
                out.write(row.toString());out.newLine();
            }
        }
        try(var out=Files.newBufferedWriter(folder.resolve(prefix+"-reviews.jsonl"))) {
            for(var e:events){
                var row=JSON.createObjectNode().put("time",e.eventTimeUs()).put("target",e.targetId())
                        .put("clip",e.clipId()).put("owner",e.canonicalEntityId()).put("reason",e.detail());
                out.write(row.toString());out.newLine();
            }
        }
        System.out.println(prefix+" frames="+frames.size()+" sweeps="+radar+" starts="+starts+" ends="+ends+" nominations="+events.size());
    }
    public void tracks(FrameTracks f){if(frames.put(f.frameIndex(),f)!=null)throw new AssertionError("duplicate");}
    public void relinkReview(AnomalyEvent e){events.add(e);}
    public void anomaly(AnomalyEvent e){if(e.detail()!=null&&e.detail().startsWith("live_visual_"))events.add(e);}
    public void urgent(FastSinkEvent e){}
    public void update(SlowSinkEvent e){}
}
