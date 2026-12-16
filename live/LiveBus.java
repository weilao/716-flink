package cn.ship716.nav.cluster;

import cn.ship716.nav.replay.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.*;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.RecordMetadata;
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
    static List<Path> recordingPaths(JsonNode c) throws java.io.IOException {
        Path dataset=Path.of(c.required("liveDataset").asText()).toAbsolutePath().normalize();
        JsonNode plan=c.get("liveRecordings");
        if(plan==null) { // Pre-catalog manifests also support --resume.
            try(var dirs=Files.list(dataset)){
                return dirs.filter(p->Files.isDirectory(p.resolve("img1"))).sorted().toList();
            }
        }
        if(!plan.isArray() || plan.isEmpty() || splitClips(c)!=(plan.size()>1))
            throw new IllegalArgumentException("Invalid recording plan or boundary mode");
        var paths=new ArrayList<Path>();
        var names=new HashSet<String>();
        int count=0;
        for(var row:plan) {
            String dir=row.required("directory").asText();
            Path relative=Path.of(dir);
            Path clip=dataset.resolve(relative).normalize();
            int frames=row.required("frames").asInt();
            if(relative.isAbsolute() || !relative.equals(relative.normalize()) || !clip.startsWith(dataset)
                    || !clip.getFileName().toString().matches("[0-9]{2}_clip[0-9]{3}")
                    || !names.add(clip.getFileName().toString()) || frames<1
                    || !Files.isDirectory(clip.resolve("img1")) || !Files.isDirectory(clip.resolve("radar")))
                throw new IllegalArgumentException("Invalid recording "+dir);
            paths.add(clip);
            count=Math.addExact(count,frames);
        }
        if(count!=c.required("liveFrameCount").asInt())throw new IllegalArgumentException("Invalid replay length");
        return List.copyOf(paths);
    }
    static Recording loadRecording(JsonNode c, List<Path> clips, Path media, int index) throws Exception {
        Path clip=clips.get(index);
        var events=FeedContinuation.read(c,clip);
        if(c.has("liveRecordings") && events.stream().filter(e->e.frame()!=null).count()
                != c.get("liveRecordings").get(index).required("frames").asInt())
            throw new java.io.IOException("Unexpected image count in "+clip);
        return prepare(clip,media,events);
    }
    private static void feed(JsonNode c, boolean resume, boolean inspect, Path runFolder) throws Exception {
        Path frames=Path.of(c.required("frames").asText()).toRealPath(), media=frames.resolve("live-media");
        List<Path> clips=recordingPaths(c);
        double pace=c.required("livePace").doubleValue();
        if(pace!=1.0 && pace!=2.0) throw new IllegalArgumentException("Unsupported replay speed");
        if(clips.isEmpty()) throw new IllegalStateException("No sensor recordings in "+frames);
        String scenario=c.required("scenarioId").asText(),run=c.required("runId").asText(),key=key(scenario,run);
        String liveClip=c.path("liveClip").asText();
        boolean playOnce=c.has("liveRecordings") || Set.of("section06","clip030").contains(liveClip);
        if(!resume) FeedContinuation.requireFresh(c);
        FeedContinuation.Cursor cursor=resume ? FeedContinuation.resolve(c,clips,media,!inspect) : null;
        if(inspect) return;
        long sequence=resume ? cursor.nextSequence() : 0;
        int frameIndex=resume ? cursor.frameIndex() : 0;
        int maxLead=c.path("liveMaxOutstandingFrames").asInt(0);
        LiveFrameWindow window=new LiveFrameWindow(Path.of(c.required("liveCredit").asText()),maxLead);
        // Keep file access and Kafka metadata discovery outside the replay clock.
        long preparation=System.nanoTime();
        int start=resume ? cursor.clipNumber() : 0;
        // Keep only the current and upcoming radar scans in memory, even for 19-clip voyages.
        Recording recording=loadRecording(c,clips,media,start);
        var loader=Executors.newSingleThreadExecutor();
        long nextClock = 0, nextWallUs = 0;
        try(var p=producer(c.required("bootstrapServers").asText(),"lz4")){
            p.partitionsFor(IMAGE);
            p.partitionsFor(RADAR);
            var sender=new OrderedSender(p);
            var cadence=new Cadence();
            long ready=System.nanoTime();
            System.out.printf(Locale.ROOT,"feed ready clips=%d prepareMs=%.1f pace=%.1f%n",
                    clips.size(),(ready-preparation)/1e6,pace);
            for(int clipNo=start;;clipNo=(clipNo+1)%clips.size()){
                int next=(clipNo+1)%clips.size();
                Future<Recording> upcoming=clips.size()>1 && (!playOnce || next!=0)
                        ? loader.submit(()->loadRecording(c,clips,media,next)) : null;
                var events=recording.events();
                int firstRow=cursor==null ? 0 : cursor.nextRow();
                var rows=FeedContinuation.plan(events,splitClips(c),clipNo==0 && (sequence==0 || firstRow>0)).rows();
                long initial=events.get(0).emittedAtUs(),wall=System.currentTimeMillis()*1000,clock=System.nanoTime();
                long firstOffset = events.stream().filter(e -> e.boundary()==null).findFirst()
                        .orElseThrow().emittedAtUs() - initial;
                if (nextClock != 0) {
                    wall = nextWallUs - firstOffset;
                    clock = nextClock - Math.round(firstOffset * 1000.0 / pace);
                }
                if(cursor!=null) {
                    wall=cursor.wallUs();
                    clock-=Math.round(cursor.elapsedUs()*1000.0/pace);
                    cursor=null;
                }
                long lastPublishedUs = firstRow > 0
                        ? events.get(rows.get(firstRow-1).index()).emittedAtUs() - initial : 0;
                for(int sourceRow=firstRow;sourceRow<rows.size();sourceRow++){
                    var row=rows.get(sourceRow);
                    var ev=events.get(row.index());
                    long offset=Math.round((ev.emittedAtUs()-initial)*1000.0/pace);
                    if(ev.frame()!=null) {
                        if(maxLead>0) clock+=window.beforeFrame(frameIndex);
                        frameIndex=Math.incrementExact(frameIndex);
                    }
                    Path ref=ev.frame()==null ? null : recording.references().get(ev.frame().frameRef());
                    ObjectNode message=wire(c,ev,initial,wall,sequence,frameIndex,ref);
                    if(row.radarEnd()) message.put("radar_end",true);
                    var record=new ProducerRecord<>(row.imageLane()?IMAGE:RADAR,key,message.toString());
                    long due=clock+offset;
                    long target=ev.frame()==null ? due : cadence.deadline(due);
                    sender.publish(record,target);
                    if(ev.frame()!=null) {
                        // First-use serialization and broker initialization can delay frame 1.
                        // Anchor once to its acknowledgement. Keep all subsequent recording gaps.
                        if(frameIndex==1) {
                            sender.drain();
                            long anchor=System.nanoTime();
                            clock+=anchor-due;
                            cadence.sent(anchor,anchor);
                        } else cadence.sent(due,sender.lastSubmit);
                    }
                    sequence=Math.incrementExact(sequence);
                    lastPublishedUs=ev.emittedAtUs()-initial;
                }
                sender.drain();
                if (playOnce && clipNo + 1 == clips.size()) {
                    if(c.has("liveRecordings") && frameIndex!=c.required("liveFrameCount").asInt())
                        throw new java.io.IOException("Incomplete replay, images sent: "+frameIndex);
                    System.out.printf(Locale.ROOT,"feed complete frames=%d elapsedMs=%.1f ackWaitMs=%.1f maxCameraLateMs=%.1f%n",
                            frameIndex,(System.nanoTime()-ready)/1e6,sender.waitNs/1e6,cadence.maxLateNs/1e6);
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
                if(upcoming!=null)recording=upcoming.get();
            }
        } finally { loader.shutdownNow(); }
    }
    // Keep absolute deadlines. After a stall, catch up at most twice as fast as the recording.
    static final class Cadence {
        private boolean started;
        private long previousDue, previousSend, maxLateNs;
        long deadline(long due) {
            if(!started) return due;
            long halfGap=Math.max(0,due-previousDue)/2;
            return due+Math.max(0,previousSend+halfGap-due);
        }
        void sent(long due,long now) {
            started=true;
            previousDue=due;
            previousSend=now;
            maxLateNs=Math.max(maxLateNs,now-due);
        }
    }

    // Prepare and pace the next record during delivery. Drain on topic changes so a
    // stopped feeder cannot acknowledge a radar event ahead of an earlier camera frame.
    static final class OrderedSender {
        private final Producer<String,String> producer;
        private final ArrayDeque<Future<RecordMetadata>> pending=new ArrayDeque<>();
        private String lane;
        long waitNs, lastSubmit;
        OrderedSender(Producer<String,String> producer) { this.producer=producer; }
        void publish(ProducerRecord<String,String> record,long deadline) throws Exception {
            long wait=deadline-System.nanoTime();
            if(wait>0) TimeUnit.NANOSECONDS.sleep(wait);
            while(!pending.isEmpty() && (!record.topic().equals(lane) || pending.size()>=8 || pending.peek().isDone()))
                confirm();
            lane=record.topic();
            lastSubmit=System.nanoTime();
            pending.add(producer.send(record));
        }
        private void confirm() throws Exception {
            long started=System.nanoTime();
            pending.getFirst().get();
            pending.removeFirst();
            waitNs+=System.nanoTime()-started;
        }
        void drain() throws Exception {
            while(!pending.isEmpty()) confirm();
        }
    }

    record Recording(List<NavInputEvent> events, Map<String,Path> references) {}
    static Recording prepare(Path clip, Path media, List<NavInputEvent> events) throws Exception {
        var workers=Executors.newFixedThreadPool(4);
        try {
            var jobs=new LinkedHashMap<String,Future<Path>>();
            for(var ev:events) if(ev.frame()!=null) {
                jobs.computeIfAbsent(ev.frame().frameRef(),name->
                    workers.submit(()->reference(clip,media,name,true)));
            }
            Map<String,Path> paths=new HashMap<>();
            for(var e:jobs.entrySet()) paths.put(e.getKey(),e.getValue().get());
            return new Recording(events,Map.copyOf(paths));
        } finally { workers.shutdownNow(); }
    }

    private static Path reference(Path clip,Path media,String ref,boolean publish) throws Exception {
        Path src=clip.resolve("img1").resolve(Path.of(ref).getFileName()).toRealPath();
        if(!src.startsWith(clip.toRealPath().resolve("img1"))) throw new IllegalArgumentException("Image outside dataset");
        String digest=HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(src)));
        Path dest=media.resolve(digest+".jpg");
        if(publish && !Files.exists(dest,LinkOption.NOFOLLOW_LINKS)) {
            try { Files.createLink(dest,src); }
            catch(FileAlreadyExistsException race) { /* Identical images can share a digest. */ }
        }
        if(publish && !Files.isRegularFile(dest,LinkOption.NOFOLLOW_LINKS))
            throw new java.io.IOException("Invalid published image "+dest);
        return dest;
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

    static boolean splitClips(JsonNode c) {
        // Old run manifests retain the single-START wire format, including --resume.
        return c.path("liveClipBoundaries").asBoolean(false)
                && (c.has("liveRecordings") || "section06".equals(c.path("liveClip").asText()));
    }

    static ObjectNode wire(JsonNode c, Path clip, Path media, NavInputEvent ev, long initial,
                           long wall, long sequence, int frameIndex, boolean publish) throws Exception {
        Path ref=ev.frame()==null ? null : reference(clip,media,ev.frame().frameRef(),publish);
        return wire(c,ev,initial,wall,sequence,frameIndex,ref);
    }
    static ObjectNode wire(JsonNode c, NavInputEvent ev, long initial, long wall, long sequence,
                           int frameIndex, Path ref) {
        long eventUs=wall+ev.eventTimeUs()-initial;
        ObjectNode body=JSON.valueToTree(ev);
        ObjectNode item=(ObjectNode)body.get(ev.frame()!=null?"frame":ev.sweep()!=null?"sweep":"boundary");
        item.put("clipId",splitClips(c) ? ev.clipId() : c.required("liveClip").asText()+"-live")
                .put("eventTimeUs",eventUs).put("emittedAtUs",wall+ev.emittedAtUs()-initial);
        if(ev.frame()!=null){
            item.remove("frameRef");
            item.put("frame_ref",ref.toString()).put("frameIndex",frameIndex);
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
                    payload=workView(payload);
                }else if(r.topic().equals(REVISION)){
                    // A proposal is a distinct observation from the fusion owner's
                    // receipt. Forward neither commands nor their raw evidence.
                    String audit=payload.path("observation").asText("");
                    if (audit.isBlank()) continue;
                    JsonNode observation=JSON.readTree(audit);
                    if(observation==null || !observation.hasNonNull("review_id"))continue;
                    ObjectNode summary=JSON.createObjectNode();
                    for(String field:List.of("review_id","attempt_id","scenario_id","run_id","clip_id",
                            "target_id","candidate_track_id","event_time_us","decision","operation","executionStatus","reason"))
                        if(observation.path(field).isValueNode())summary.set(field,observation.get(field));
                    kind="review_outcome";
                    payload=summary;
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

    static ObjectNode workView(JsonNode payload) {
        var view=JSON.createObjectNode().put("id",payload.path("id").asText()).put("kind",payload.path("kind").asText());
        JsonNode body=payload.path("body");
        for(String field:List.of("content","error","status","pid","generatedTokens","requestId","workType","reason","phase"))
            if(body.path(field).isValueNode()) view.set(field,body.get(field));
        JsonNode meta=body.at("/evidence/live_review");
        if (meta.isObject()) {
            var info=view.putObject("review");
            for (String field : List.of("review_id","attempt_id","target_id","operator_number","trigger_us",
                    "trigger_frame","clip_id","reason","evidence_frame","evidence_age_ms","measured_range_m",
                    "candidate_track_id","history_only"))
                if (meta.path(field).isValueNode()) info.set(field,meta.get(field));
        }
        return view;
    }
}
