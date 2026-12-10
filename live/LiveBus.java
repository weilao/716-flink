package cn.ship716.nav.cluster;

import cn.ship716.nav.replay.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.*;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import static cn.ship716.nav.cluster.KafkaSupport.*;

/** Reference-only camera and radar publisher, plus a read-committed gateway subscriber. */
public final class LiveBus {
    public static void main(String[] args) throws Exception {
        JsonNode cfg=JSON.readTree(Files.readAllBytes(Path.of(args[1])));
        if ("feed".equals(args[0])) {
            if(args.length!=2 && !(args.length==3 && "--resume".equals(args[2])))
                throw new IllegalArgumentException("Use feed <job.json> [--resume]");
            try(var lease=new FeedContinuation.Lease(Path.of(args[1]))){
                feed(cfg,args.length==3,false,Path.of(args[1]).toAbsolutePath().getParent());
            }
        } else if ("feed-inspect".equals(args[0])) {
            feed(cfg,true,true,null);
        }
        else if ("observe".equals(args[0])) observe(cfg, args.length>2 ? args[2] : "all");
        else if ("offsets".equals(args[0])) {
            var props=Map.<String,Object>of("bootstrap.servers",cfg.required("bootstrapServers").asText());
            try(var c=new KafkaConsumer<String,String>(props,new StringDeserializer(),new StringDeserializer())){
                var parts=List.of(new org.apache.kafka.common.TopicPartition(IMAGE,0),new org.apache.kafka.common.TopicPartition(RADAR,0),new org.apache.kafka.common.TopicPartition(SLOW,0));
                var out=JSON.createObjectNode();c.endOffsets(parts).forEach((p,n)->out.put(p.topic(),n));System.out.println(out);
            }
        }
        else throw new IllegalArgumentException("Use feed or observe");
    }
    private static void feed(JsonNode c, boolean resume, boolean inspect, Path runFolder) throws Exception {
        Path frames=Path.of(c.required("frames").asText()).toRealPath(), media=frames.resolve("live-media");
        List<Path> clips;
        Path dataset=Path.of(c.required("liveDataset").asText());
        try(var dirs=Files.list(dataset)){
            clips=dirs.filter(p->Files.isDirectory(p.resolve("img1"))).sorted().toList();
        }
        double pace=c.required("livePace").doubleValue();
        if(pace!=1.0 && pace!=2.0) throw new IllegalArgumentException("Unsupported replay speed");
        if(clips.isEmpty()) throw new IllegalStateException("No sensor recordings in "+frames);
        String scenario=c.required("scenarioId").asText(),run=c.required("runId").asText(),key=key(scenario,run);
        String liveClip=c.path("liveClip").asText();
        boolean playOnce=Set.of("section06","clip030").contains(liveClip);
        var reader=new UsvTrackClipReader();
        if(!resume) FeedContinuation.requireFresh(c);
        FeedContinuation.Cursor cursor=resume ? FeedContinuation.resolve(c,clips,media,!inspect) : null;
        if(inspect) return;
        long sequence=resume ? cursor.nextSequence() : 0;
        int frameIndex=resume ? cursor.frameIndex() : 0;
        int maxLead=c.path("liveMaxOutstandingFrames").asInt(0);
        LiveFrameWindow window=new LiveFrameWindow(Path.of(c.required("liveCredit").asText()),maxLead);
        // A single-clip live feed can reuse the recorded event metadata on each pass.
        // Images are still published from their original files in the original order.
        List<NavInputEvent> repeatedClip = null;
        long nextClock = 0, nextWallUs = 0;
        try(var p=producer(c.required("bootstrapServers").asText(),"lz4")){
            for(int clipNo=resume ? cursor.clipNumber() : 0;;clipNo=(clipNo+1)%clips.size()){
                Path clip=clips.get(clipNo);
                List<NavInputEvent> events = repeatedClip;
                if (events == null) {
                    events = reader.read(clip,null,scenario,run,FaultInjectionConfig.none(),ClipSlices.parse(null));
                    if (clips.size() == 1) repeatedClip = events;
                }
                long initial=events.get(0).emittedAtUs(),wall=System.currentTimeMillis()*1000,clock=System.nanoTime();
                long firstOffset = events.stream().filter(e -> e.boundary()==null).findFirst()
                        .orElseThrow().emittedAtUs() - initial;
                if (nextClock != 0) {
                    wall = nextWallUs - firstOffset;
                    clock = nextClock - Math.round(firstOffset * 1000.0 / pace);
                }
                int firstRow=0;
                if(cursor!=null) {
                    wall=cursor.wallUs();
                    clock-=Math.round(cursor.elapsedUs()*1000.0/pace);
                    firstRow=cursor.nextRow();
                    cursor=null;
                }
                long lastPublishedUs = firstRow > 0
                        ? events.get(firstRow - 1).emittedAtUs() - initial : 0;
                for(int sourceRow=firstRow;sourceRow<events.size();sourceRow++){
                    var ev=events.get(sourceRow);
                    if(ev.boundary()!=null && (sequence>0 || ev.boundary().phase()!=ClipBoundaryEvent.Phase.START)) continue;
                    if(ev.frame()!=null && maxLead>0)window.beforeFrame(frameIndex);
                    long offset=Math.round((ev.emittedAtUs()-initial)*1000.0/pace);
                    long wait=clock+offset-System.nanoTime();
                    if(wait>0) TimeUnit.NANOSECONDS.sleep(wait);
                    else if(wait < -TimeUnit.MILLISECONDS.toNanos(60)) {
                        // Credit waits must not turn the next recorded frames into a catch-up burst.
                        clock=System.nanoTime()-offset;
                    }
                    if(ev.frame()!=null) frameIndex=Math.incrementExact(frameIndex);
                    ObjectNode message=wire(c,clip,media,ev,initial,wall,sequence,frameIndex,true);
                    p.send(new ProducerRecord<>(ev.sweep()==null?IMAGE:RADAR,key,message.toString())).get();
                    sequence=Math.incrementExact(sequence);
                    lastPublishedUs=ev.emittedAtUs()-initial;
                }
                if (playOnce && clipNo + 1 == clips.size()) {
                    // Each send above has received its Kafka acknowledgement, including the last radar event.
                    var end = JSON.createObjectNode().put("runId",run).put("clip",liveClip)
                            .put("lastFrameIndex",frameIndex).put("lastSequence",sequence-1)
                             .put("finishedAtMs",System.currentTimeMillis());
                    Path temp=Files.createTempFile(runFolder,"feed-eof-",".tmp");
                    Files.write(temp,JSON.writeValueAsBytes(end));
                    Files.move(temp,runFolder.resolve("feed-eof.json"),
                            StandardCopyOption.ATOMIC_MOVE,StandardCopyOption.REPLACE_EXISTING);
                    return;
                }
                // Continue on the recording clock at the normal frame interval.
                long gapUs = framePeriodUs(events);
                nextClock = clock + Math.round((lastPublishedUs + gapUs) * 1000.0 / pace);
                nextWallUs = wall + lastPublishedUs + gapUs;
            }
        }
    }
    private static long framePeriodUs(List<NavInputEvent> events) {
        long first = Long.MIN_VALUE;
        for (NavInputEvent event : events) {
            if (event.frame() == null) continue;
            if (first != Long.MIN_VALUE && event.emittedAtUs() > first)
                return event.emittedAtUs() - first;
            first = event.emittedAtUs();
        }
        return 40_000L;  // One-frame recordings have no pair for measuring their cadence.
    }

    static ObjectNode wire(JsonNode c, Path clip, Path media, NavInputEvent ev, long initial,
                           long wall, long sequence, int frameIndex, boolean publish) throws Exception {
        long eventUs=wall+ev.eventTimeUs()-initial;
        ObjectNode body=JSON.valueToTree(ev);
        ObjectNode item=(ObjectNode)body.get(ev.frame()!=null?"frame":ev.sweep()!=null?"sweep":"boundary");
        item.put("clipId",c.required("liveClip").asText()+"-live").put("eventTimeUs",eventUs).put("emittedAtUs",wall+ev.emittedAtUs()-initial);
        if(ev.frame()!=null){
            Path src=clip.resolve("img1").resolve(Path.of(ev.frame().frameRef()).getFileName()).toRealPath();
            if(!src.startsWith(clip.toRealPath().resolve("img1"))) throw new IllegalArgumentException("Image outside dataset");
            String digest=HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(src)));
            Path dest=media.resolve(digest+".jpg");
            if(publish && !Files.exists(dest)) Files.createLink(dest,src);
            item.remove("frameRef");
            item.put("frame_ref",dest.toString()).put("frameIndex",frameIndex);
        }else if(ev.sweep()!=null){
            for(JsonNode point:item.path("points"))
                if(point.has("eventTimeUs")) ((ObjectNode)point).put("eventTimeUs",wall+point.get("eventTimeUs").asLong()-initial);
        }
        ObjectNode message=JSON.createObjectNode().put("sequence",sequence).put("last_clip",false)
                .put("ordered_lane",true).put("unique_image_times",ev.frame()!=null);
        message.set("event",body);
        return message;
    }
    private static void observe(JsonNode c, String lane) throws Exception {
        if (!Set.of("all", "raw", "results").contains(lane)) throw new IllegalArgumentException("Unknown observer lane");
        Properties props=new Properties();
        props.put("bootstrap.servers",c.required("bootstrapServers").asText());
        props.put("group.id","live-dashboard-"+UUID.randomUUID());
        props.put("enable.auto.commit","false"); props.put("auto.offset.reset","earliest");
        props.put("isolation.level","read_committed"); props.put("max.partition.fetch.bytes","16777216");
        String work=c.required("workTopic").asText(), scope=key(c.required("scenarioId").asText(),c.required("runId").asText());
        try(var consumer=new KafkaConsumer<String,String>(props,new StringDeserializer(),new StringDeserializer())){
            var partitions=new ArrayList<org.apache.kafka.common.TopicPartition>();
            var topics = new ArrayList<String>();
            if (!lane.equals("results")) topics.add(IMAGE);
            if (!lane.equals("raw")) topics.addAll(List.of(FAST,SLOW,RADAR,REVISION,work,"sink.entity.v2"));
            for(String topic:topics)
                for(var p:consumer.partitionsFor(topic))partitions.add(new org.apache.kafka.common.TopicPartition(topic,p.partition()));
            consumer.assign(partitions);
            var ends=consumer.endOffsets(partitions);
            var begins=consumer.beginningOffsets(partitions);
            long createdMs=Files.getLastModifiedTime(Path.of(c.required("liveCredit").asText()).resolveSibling("job.json")).toMillis();
            Map<org.apache.kafka.common.TopicPartition,Long> times=new HashMap<>();
            partitions.forEach(p->times.put(p,Math.max(0,createdMs-60000)));
            var offsets=consumer.offsetsForTimes(times);
            for(var p:partitions){
                long offset=offsets.get(p)==null?ends.get(p):offsets.get(p).offset();
                if(p.topic().equals(SLOW))offset=c.path("runJournalStartOffset").asLong(offset);
                if(p.topic().equals(RADAR))offset=c.path("replayRadarOffset").asLong(offset);
                if(p.topic().equals(work))offset=begins.get(p);
                if(p.topic().equals(IMAGE)) {
                    offset=Math.max(c.path("replayImageOffset").asLong(offset),ends.get(p)-48);
                }
                if(p.topic().equals(RADAR))offset=Math.max(offset,ends.get(p)-2200);
                if("1".equals(System.getenv("PREVIEW_SCHEMA_PROBE")))offset=Math.max(offset,ends.get(p)-40);
                consumer.seek(p,Math.max(begins.get(p),offset));
            }
            for(;;) for(var r:consumer.poll(Duration.ofMillis(100))){
                if(!scope.equals(r.key()) && !(r.topic().equals("sink.entity.v2") && r.key()!=null && r.key().startsWith(scope+"|"))) continue;
                var header=r.headers().lastHeader("journal");
                String kind=header==null?"":new String(header.value(),StandardCharsets.UTF_8);
                if("tracks".equals(kind) && r.offset()<ends.get(new org.apache.kafka.common.TopicPartition(r.topic(),r.partition()))-3000)continue;
                JsonNode payload=JSON.readTree(r.value());
                if(r.topic().equals(IMAGE)){
                    var f=payload.at("/event/frame");
                    if(!f.isObject() || !f.path("frameIndex").canConvertToInt() || !f.path("eventTimeUs").canConvertToLong()) continue;
                    String ref=f.path("frame_ref").asText(f.path("frameRef").asText(""));
                    int slash=Math.max(ref.lastIndexOf('/'),ref.lastIndexOf((char)92));
                    String name=ref.substring(slash+1);
                    if(!name.matches("[a-f0-9]{64}[.]jpg")) continue;
                    kind="raw_frame";
                    payload=JSON.createObjectNode().put("index",f.get("frameIndex").intValue())
                        .put("time",f.get("eventTimeUs").longValue()).put("media",name)
                        .put("clipId",f.path("clipId").asText()).put("runId",c.required("runId").asText());
                }else if(r.topic().equals(work)){
                    var view=JSON.createObjectNode().put("id",payload.path("id").asText()).put("kind",payload.path("kind").asText());
                    JsonNode body=payload.path("body");
                    for(String field:List.of("content","error","status","pid","generatedTokens","requestId","workType","reason"))
                        if(body.has(field)) view.set(field,body.get(field));
                    payload=view;
                }else if(r.topic().equals(RADAR)){
                    var sweep=payload.at("/event/sweep");
                    if(!sweep.isObject()) continue;
                    var view=JSON.createObjectNode().put("clipId",sweep.path("clipId").asText())
                            .put("eventTimeUs",sweep.path("eventTimeUs").asLong());
                    var points=view.putArray("points");
                    for(var p:sweep.path("points")){
                        var tuple=points.addArray();
                        for(String k:List.of("x","z","u","v","rangeM")){
                            var v=p.get(k);
                            if(v!=null && v.isNumber() && Double.isFinite(v.doubleValue()))tuple.add(v.doubleValue());
                            else tuple.addNull();
                        }
                    }
                    view.put("count",points.size());
                    payload=view;
                }else if("sink.entity.v2".equals(r.topic()) && "track_update".equalsIgnoreCase(payload.path("type").asText())) continue;
                if(payload instanceof ObjectNode obj){
                    var assessments=obj.get("radarPointAssessments");
                    if(assessments==null)assessments=obj.get("radar_point_assessments");
                    if(assessments!=null && assessments.isArray() && !obj.has("radarBackgroundIndices")){
                        var bg=obj.putArray("radarBackgroundIndices");
                        for(int i=0;i<assessments.size();i++){
                            var a=assessments.get(i);
                            if(a.path("backgroundCandidate").asBoolean(a.path("background_candidate").asBoolean()))
                                bg.add(a.path("pointIndex").asInt(a.path("point_index").asInt(i)));
                        }
                    }
                    obj.remove(List.of("radarPointAssessments","radar_point_assessments","evidenceImages","shadowRadarClusters"));
                }
                var line=JSON.createObjectNode().put("topic",r.topic()).put("journal",kind).put("offset",r.offset()).put("ts",r.timestamp());
                line.set("data",payload);
                System.out.println(line);
            }
        }
    }
}
