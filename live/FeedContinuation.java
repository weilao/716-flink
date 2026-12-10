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

/** Resume the synchronous reference producer at a verified pair of Kafka offsets. */
final class FeedContinuation {
    record Cursor(long nextSequence, int frameIndex, int clipNumber, int nextRow,
                  long wallUs, long elapsedUs, long lastEventUs, long lastEmittedUs) {}
    record Row(int index, int framesThrough, boolean camera) {}
    record SourceClip(List<Row> rows, int frames) {}
    record Position(int clip, int row, long pass, int frames, boolean camera) {}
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
            if (events.isEmpty() || events.get(0).boundary() == null ||
                events.get(0).boundary().phase() != ClipBoundaryEvent.Phase.START)
                throw new IOException("Recording has no initial START boundary: " + path);
            List<Row> data = new ArrayList<>();
            int frames = 0;
            for (int i = 0; i < events.size(); i++) {
                var ev = events.get(i);
                if (ev.boundary() != null) continue;
                if ((ev.frame() == null) == (ev.sweep() == null)) throw new IOException("Invalid input event");
                if (ev.frame() != null) frames++;
                data.add(new Row(i, frames, ev.frame() != null));
            }
            if (data.isEmpty()) throw new IOException("Empty recording: " + path);
            result.add(new SourceClip(List.copyOf(data), frames));
        }
        return result;
    }

    static Position locate(List<SourceClip> index, long sequence) {
        if (sequence < 0) throw new IllegalArgumentException("Negative sequence");
        if (sequence == 0) return new Position(0, 0, 0, 0, false);
        long cycle = index.stream().mapToLong(x -> x.rows.size()).sum();
        long cycleFrames = index.stream().mapToLong(SourceClip::frames).sum();
        long pass = (sequence - 1) / cycle, inCycle = (sequence - 1) % cycle;
        long frames = Math.multiplyExact(pass, cycleFrames);
        for (int i = 0; i < index.size(); i++) {
            SourceClip clip = index.get(i);
            if (inCycle < clip.rows.size()) {
                Row row = clip.rows.get((int)inCycle);
                return new Position(i, row.index, pass, Math.toIntExact(Math.addExact(frames, row.framesThrough)), row.camera);
            }
            inCycle -= clip.rows.size();
            frames += clip.frames;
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
                boolean image = ev.sweep() == null;
                long relativeOffset = image ? pos.frames : seq - pos.frames - 1;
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
                if (!JSON.readTree(expected.toString()).equals(record.message))
                    throw new IOException("Recorded sensor payload differs at sequence " + seq);
                cursor = new Cursor(Math.addExact(seq,1),pos.frames,pos.clip,pos.row+1,wall,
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
