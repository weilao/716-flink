package cn.ship716.nav.cluster;

import java.nio.file.*;
import java.util.*;
import static cn.ship716.nav.cluster.KafkaSupport.JSON;

/** Read real camera/radar inputs and exercise both feed plans without publishing any Kafka data.
 * Pass a JSON array of section job configs; --prepare also runs the producer's media preparation.
 */
public final class LiveCatalogAudit {
    public static void main(String[] args) throws Exception {
        boolean prepare=args.length==2 && "--prepare".equals(args[1]);
        for(var cfg:JSON.readTree(Files.readAllBytes(Path.of(args[0])))){
            List<Path> paths=LiveBus.recordingPaths(cfg);
            boolean split=LiveBus.splitClips(cfg);
            int total=0;
            List<FeedContinuation.SourceClip> plans=new ArrayList<>();
            for(int i=0;i<paths.size();i++){
                long start=System.nanoTime();
                Path dir=paths.get(i);
                var recording=prepare ?
                    LiveBus.loadRecording(cfg,paths,Path.of(cfg.required("frames").asText()).resolve("live-media"),i) :
                    new LiveBus.Recording(FeedContinuation.read(cfg,dir),Map.of());
                var events=recording.events();
                var plan=FeedContinuation.plan(events,split,i==0);
                plans.add(plan);
                var single=FeedContinuation.plan(events,false,true);
                int frames=0, radar=0;
                long time=Long.MIN_VALUE, first=-1, last=-1, maxGap=0;
                for(var ev:events){
                    if(!ev.clipId().equals(dir.getFileName().toString()) || ev.emittedAtUs()<time)
                        throw new AssertionError("clip or time order "+dir);
                    time=ev.emittedAtUs();
                    if(ev.sweep()!=null)radar++;
                    if(ev.frame()==null)continue;
                    if(ev.frame().frameIndex()!=++frames || time<=last)throw new AssertionError("camera clock "+dir);
                    if(first<0)first=time;
                    else maxGap=Math.max(maxGap,time-last);
                    last=time;
                    if(prepare){
                        Path ref=recording.references().get(ev.frame().frameRef());
                        if(!Files.isRegularFile(ref,LinkOption.NOFOLLOW_LINKS) || Files.size(ref)==0)
                            throw new AssertionError("frame reference "+ref);
                        var wire=LiveBus.wire(cfg,ev,events.get(0).emittedAtUs(),0,0,total+frames,ref);
                        if(wire.at("/event/frame/frameIndex").asInt()!=total+frames ||
                           !wire.at("/event/frame/frame_ref").asText().equals(ref.toString()))
                            throw new AssertionError("wire mapping "+ref);
                    }
                }
                if(frames!=cfg.required("liveRecordings").get(i).required("frames").asInt() || radar==0 ||
                   single.frames()!=frames || plan.frames()!=frames || single.rows().size()!=frames+radar+1 ||
                   plan.rows().size()!=frames+radar+(split?3:1))
                    throw new AssertionError("camera/radar plan "+dir+" "+frames+" "+radar);
                total+=frames;
                System.out.println("READ "+JSON.createObjectNode().put("section",cfg.path("liveClip").asText())
                    .put("clip",dir.getFileName().toString()).put("frames",frames).put("radar",radar)
                    .put("lastIndex",total).put("durationUs",last-first).put("maxGapUs",maxGap)
                    .put("prepared",prepare).put("readMs",(System.nanoTime()-start)/1_000_000));
            }
            if(total!=cfg.required("liveFrameCount").asInt())throw new AssertionError("section frame count");
            int sequence=0, before=0;
            for(int i=0;i<plans.size();i++){
                for(var row:plans.get(i).rows()){
                    var p=FeedContinuation.locate(plans,sequence++);
                    if(p.pass()!=0 || p.clip()!=i || p.frames()!=before+row.framesThrough()
                            || p.radarEnd()!=row.radarEnd() || p.camera()!=row.imageLane())
                        throw new AssertionError("wrong resume cursor "+i+" "+sequence);
                }
                before+=plans.get(i).frames();
            }
        }
    }
}
