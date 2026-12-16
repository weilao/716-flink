package cn.ship716.nav.cluster;

import cn.ship716.nav.replay.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.file.*;
import java.nio.channels.*;
import java.time.Duration;
import java.util.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import static cn.ship716.nav.cluster.KafkaSupport.*;

/** Resume the reference producer at a verified pair of Kafka offsets. */
final class FeedContinuation {
    record Cursor(long nextSequence, int frameIndex, int clipNumber, int nextRow,
                  long wallUs, long elapsedUs, long lastEventUs, long lastEmittedUs) {}
    record Row(int index, int framesThrough, int imagesThrough, boolean imageLane, boolean radarEnd) {}
    record SourceClip(List<Row> rows, int frames, int images, boolean split) {}
    record Position(int clip, int row, long pass, int frames, boolean camera, long offset, int nextRow,
                    boolean radarEnd) {}
    record Sample(TopicPartition partition, long offset, JsonNode message) {}
    private static final int TAIL = 3;

    static class Lease implements AutoCloseable {
        final FileChannel channel;
        Lease(Path config) throws IOException {
            channel = FileChannel.open(config.toRealPath().resolveSibling("live-feed.lock"),
                StandardOpenOption.WRITE, StandardOpenOption.CREATE, LinkOption.NOFOLLOW_LINKS);
            try {
                if (channel.tryLock() == null) throw new IOException("Another feeder owns this run");
                noOtherFeeder(config);
            } catch (IOException | RuntimeException e) {
                channel.close();
                throw e;
            }
        }
        @Override public void close() throws IOException { channel.close(); }
    }

    static void noOtherFeeder(Path config) throws IOException {
        Path actual = config.toRealPath();
        try (var pids = Files.newDirectoryStream(Path.of("/proc"), "[0-9]*")) {
            for (Path pid : pids) {
                if (pid.getFileName().toString().equals(Long.toString(ProcessHandle.current().pid()))) continue;
                String cmd;
                try { cmd = Files.readString(pid.resolve("cmdline")); }
                catch (NoSuchFileException | AccessDeniedException | java.nio.charset.CharacterCodingException gone) { continue; }
                String[] args = cmd.split("\\x00");
                if (args.length == 0 || !Path.of(args[0]).getFileName().toString().equals("java")) continue;
                for (int i = 0; i + 2 < args.length; i++) {
                    if (!args[i].equals(LiveBus.class.getName()) || !args[i+1].equals("feed")) continue;
                    Path other = Path.of(args[i+2]);
                    if (!other.isAbsolute()) other = pid.resolve("cwd").resolve(other);
                    if (Files.isSameFile(actual, other)) throw new IOException("Existing feeder PID " + pid.getFileName());
                }
            }
        }
    }

    static List<NavInputEvent> read(JsonNode c, Path clip) throws IOException {
        return new UsvTrackClipReader().read(clip,null,c.required("scenarioId").asText(),
            c.required("runId").asText(),FaultInjectionConfig.none(),ClipSlices.parse(null));
    }

    static List<SourceClip> index(JsonNode c, List<Path> clips) throws IOException {
        List<SourceClip> result = new ArrayList<>();
        for (Path path : clips) {
            List<NavInputEvent> events = read(c, path);
            result.add(plan(events, LiveBus.splitClips(c), result.isEmpty()));
        }
        return result;
    }

    static SourceClip plan(List<NavInputEvent> events, boolean split, boolean first) throws IOException {
        if (events.size()<3 || events.get(0).boundary()==null ||
                events.get(0).boundary().phase()!=ClipBoundaryEvent.Phase.START ||
                events.get(events.size()-1).boundary()==null ||
                events.get(events.size()-1).boundary().phase()!=ClipBoundaryEvent.Phase.END)
            throw new IOException("Incomplete recording boundaries");
        var rows = new ArrayList<Row>();
        int frames=0, images=0;
        for(int i=0;i<events.size();i++) {
            var event=events.get(i);
            if(event.boundary()!=null) {
                if (!split && !(first && i==0)) continue;
                if (event.boundary().phase()==ClipBoundaryEvent.Phase.END)
                    rows.add(new Row(i,frames,images,false,true));
            } else if ((event.frame()==null)==(event.sweep()==null)) throw new IOException("Invalid input event");
            if (event.frame()!=null) frames++;
            boolean image=event.sweep()==null;
            if (image) images++;
            rows.add(new Row(i,frames,images,image,false));
        }
        if (frames==0) throw new IOException("Empty recording");
        return new SourceClip(List.copyOf(rows),frames,images,split);
    }

    static Position locate(List<SourceClip> index, long sequence) {
        if (sequence < 0) throw new IllegalArgumentException("Negative sequence");
        long size = index.stream().mapToLong(x -> x.rows.size()).sum();
        // Legacy looping recordings only have one START in the entire run.
        if (index.get(0).split && sequence>=size) throw new IllegalArgumentException("Past final clip");
        long pass = sequence<size ? 0 : 1+(sequence-size)/(size-1);
        long inCycle = pass==0 ? sequence : 1+(sequence-size)%(size-1);
        long cycleFrames = index.stream().mapToLong(SourceClip::frames).sum();
        long frames = Math.multiplyExact(pass, cycleFrames);
        long images = frames;
        for (int i = 0; i < index.size(); i++) {
            SourceClip clip = index.get(i);
            if (inCycle < clip.rows.size()) {
                Row row = clip.rows.get((int)inCycle);
                long imageCount = Math.addExact(images,row.imagesThrough);
                int next = (int)inCycle+1;
                return new Position(i,row.index,pass,Math.toIntExact(Math.addExact(frames,row.framesThrough)),
                        row.imageLane,row.imageLane ? imageCount-1 : sequence-imageCount,next,row.radarEnd);
            }
            inCycle -= clip.rows.size();
            frames += clip.frames;
            images += clip.images;
        }
        throw new IllegalStateException("Missing recording position");
    }

    static long number(JsonNode object, String name) {
        JsonNode value = object.required(name);
        if (!value.isIntegralNumber() || !value.canConvertToLong()) throw new IllegalArgumentException("Invalid " + name);
        return value.longValue();
    }

    static void requireFresh(JsonNode c) throws IOException {
        Map<String,Object> props=Map.of("bootstrap.servers",c.required("bootstrapServers").asText(),
            "enable.auto.commit",false,"isolation.level","read_committed","default.api.timeout.ms",12000);
        try(var consumer=new KafkaConsumer<String,String>(props,new StringDeserializer(),new StringDeserializer())){
            for(String topic:List.of(IMAGE,RADAR)){
                var parts=consumer.partitionsFor(topic);
                if(parts.size()!=1 || parts.get(0).partition()!=0) throw new IOException("Ambiguous input partition: "+topic);
                var p=new TopicPartition(topic,0);
                long end=consumer.endOffsets(List.of(p)).get(p);
                long start=number(c,topic.equals(IMAGE)?"replayImageOffset":"replayRadarOffset");
                if(start!=end) throw new IOException("Fresh feed needs empty run input: "+p+" start="+start+" end="+end+
                        ". Existing runs require verified --resume");
            }
        }
    }

    static Cursor resolve(JsonNode c, List<Path> clips, Path media, boolean stable) throws Exception {
        String scope = key(c.required("scenarioId").asText(),c.required("runId").asText());
        Map<String,Object> props = Map.of("bootstrap.servers", c.required("bootstrapServers").asText(),
            "enable.auto.commit",false, "isolation.level","read_committed","max.partition.fetch.bytes",16777216,
            "max.poll.records",2,"auto.offset.reset","none","default.api.timeout.ms",12000);
        try (var consumer = new KafkaConsumer<String,String>(props,new StringDeserializer(),new StringDeserializer())) {
            List<TopicPartition> parts = List.of(new TopicPartition(IMAGE,0), new TopicPartition(RADAR,0));
            for (var p : parts) {
                var metadata = consumer.partitionsFor(p.topic());
                if (metadata.size() != 1 || metadata.get(0).partition() != 0)
                    throw new IOException("Per-run start offsets require one partition per input topic");
            }
            consumer.assign(parts);
            var ends = consumer.endOffsets(parts);
            var begins = consumer.beginningOffsets(parts);
            var starts = Map.of(parts.get(0), number(c,"replayImageOffset"), parts.get(1), number(c,"replayRadarOffset"));
            TreeMap<Long,Sample> tail = new TreeMap<>();
            long total = 0;
            for (var p : parts) {
                long start = starts.get(p), end = ends.get(p);
                if (start < 0 || start > end) throw new IOException("Invalid run start offset for " + p);
                total = Math.addExact(total, end-start);
                long from = Math.max(start, end-TAIL);
                if (from < begins.get(p)) throw new IOException("Required input tail has expired for " + p);
                consumer.seek(p, from);
            }
            if (total < 1) throw new IOException("No confirmed input for continuation");
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            for (;;) {
                boolean done = true;
                for (var p : parts) if (consumer.position(p) < ends.get(p)) done = false;
                if (done) break;
                if (System.nanoTime() > deadline) throw new IOException("Input tail read timed out");
                for (var record : consumer.poll(Duration.ofMillis(300))) {
                    var p = new TopicPartition(record.topic(),record.partition());
                    if (record.offset() >= ends.get(p)) continue;
                    if (!scope.equals(record.key())) throw new IOException("Other run in required offset range: " + p);
                    var message = JSON.readTree(record.value());
                    long seq = number(message,"sequence");
                    if (tail.put(seq,new Sample(p,record.offset(),message)) != null) throw new IOException("Repeated sequence " + seq);
                }
            }
            long expectedRows = parts.stream().mapToLong(p -> Math.min(TAIL,ends.get(p)-starts.get(p))).sum();
            if (tail.size() != expectedRows || tail.isEmpty() || tail.lastKey() != total-1)
                throw new IOException("Last sequence disagrees with run offsets or there is a gap");
            List<SourceClip> plan = index(c, clips);
            int cachedClip = -1;
            List<NavInputEvent> events = List.of();
            Map<String,Long> anchor = new HashMap<>();
            Cursor cursor = null;
            for (var entry : tail.entrySet()) {
                long seq = entry.getKey();
                Sample record = entry.getValue();
                Position pos = locate(plan, seq);
                if (pos.clip != cachedClip) { events = read(c, clips.get(pos.clip)); cachedClip = pos.clip; }
                NavInputEvent ev = events.get(pos.row);
                boolean image = pos.camera;
                long relativeOffset = pos.offset;
                if (!record.partition.topic().equals(image ? IMAGE : RADAR) ||
                    record.offset != Math.addExact(starts.get(record.partition),relativeOffset))
                    throw new IOException("Recording position disagrees with physical Kafka offset, sequence " + seq);
                JsonNode item = record.message.required("event").required(ev.boundary()!=null ? "boundary" : image ? "frame" : "sweep");
                long eventUs = number(item,"eventTimeUs"), emittedUs = number(item,"emittedAtUs");
                long initial = events.get(0).emittedAtUs();
                long wall = Math.subtractExact(eventUs,Math.subtractExact(ev.eventTimeUs(),initial));
                if (wall <= 0 || emittedUs != Math.addExact(wall,Math.subtractExact(ev.emittedAtUs(),initial)))
                    throw new IOException("Timestamp mismatch at sequence " + seq);
                String pass = pos.pass + "/" + pos.clip;
                Long previous = anchor.putIfAbsent(pass,wall);
                if (previous != null && previous.longValue() != wall) throw new IOException("Recording time origin changed within clip");
                ObjectNode expected = LiveBus.wire(c,clips.get(pos.clip),media,ev,initial,wall,seq,pos.frames,false);
                if(pos.radarEnd) expected.put("radar_end",true);
                if (!JSON.readTree(expected.toString()).equals(record.message))
                    throw new IOException("Recorded sensor payload differs at sequence " + seq);
                cursor = new Cursor(Math.addExact(seq,1),pos.frames,pos.clip,pos.nextRow,wall,
                    Math.subtractExact(ev.emittedAtUs(),initial),eventUs,emittedUs);
            }
            if (stable) {
                Thread.sleep(1200);
                if (!consumer.endOffsets(parts).equals(ends)) throw new IOException("Input advanced during handoff");
            }
            ObjectNode stamp = JSON.createObjectNode().put("runId",c.required("runId").asText())
                .put("imageEndExclusive",ends.get(parts.get(0))).put("radarEndExclusive",ends.get(parts.get(1)))
                .put("lastSequence",cursor.nextSequence-1).put("lastFrameIndex",cursor.frameIndex)
                .put("lastEventTimeUs",cursor.lastEventUs).put("lastEmittedAtUs",cursor.lastEmittedUs)
                .put("clip",clips.get(cursor.clipNumber).getFileName().toString()).put("nextSourceRow",cursor.nextRow)
                .put("verifiedTailRecords",tail.size()).put("stableEndRequired",stable);
            System.out.println(stamp);
            return cursor;
        }
    }
}
