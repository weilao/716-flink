package cn.ship716.nav.cluster;



import cn.ship716.nav.contract.ImageFrameEvent;

import cn.ship716.nav.replay.*;

import com.fasterxml.jackson.databind.node.ObjectNode;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;

import org.apache.kafka.clients.producer.ProducerRecord;

import org.apache.kafka.clients.producer.RecordMetadata;



import java.net.*;

import java.nio.file.*;

import java.util.*;

import java.util.concurrent.*;



import static cn.ship716.nav.cluster.KafkaSupport.*;



/** Emits one ordered, reference-only replay per unique scenario/run key. */

public final class KafkaReplayProducer {

    private record LaneOrder(boolean image, boolean radar, boolean uniqueImageTimes) {}

    private static LaneOrder laneOrder(java.util.List<NavInputEvent> events) {
        boolean orderedImage = true, orderedRadar = true, uniqueImageTimes = true;
        long imageTime = Long.MIN_VALUE, radarTime = Long.MIN_VALUE;
        for (var event : events) {
            if (event.frame() != null) {
                orderedImage &= event.eventTimeUs() >= imageTime;
                uniqueImageTimes &= event.eventTimeUs() > imageTime;
                imageTime = event.eventTimeUs();
            } else if (event.sweep() != null) {
                orderedRadar &= event.eventTimeUs() >= radarTime;
                radarTime = event.eventTimeUs();
            }
        }
        return new LaneOrder(orderedImage, orderedRadar, uniqueImageTimes);
    }

    public static void main(String[] args) throws Exception {

        var options = options(args, "bootstrap", "clip", "scenario-dir", "scenario", "scenario-id", "run-id", "pace-factor",

                "faults", "max-frames", "serve-frames-port", "frame-host", "frame-bind", "clip-slices");

        boolean scene = options.containsKey("scenario-dir");

        if (scene == options.containsKey("clip")) throw new IllegalArgumentException("Use --clip or --scenario-dir");

        Path root = Path.of(required(options, scene ? "scenario-dir" : "clip")).toRealPath();

        String scenario = options.containsKey("scenario-id") ? options.get("scenario-id") : required(options, "scenario");

        if (!scenario.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")) throw new IllegalArgumentException("Unsafe scenario-id");

        String run = required(options, "run-id"), key = key(scenario, run);

        ClipSlices slices = ClipSlices.parse(options.get("clip-slices"));

        double pace = Double.parseDouble(options.getOrDefault("pace-factor", "1"));

        int remaining = Integer.parseInt(options.getOrDefault("max-frames", "2147483647"));

        if (!Double.isFinite(pace) || pace < 0 || remaining < 1) throw new IllegalArgumentException("Invalid replay limits");

        var faults = options.containsKey("faults") ? FaultInjectionConfig.fromJson(Path.of(options.get("faults")))

                : FaultInjectionConfig.none();

        var clips = new UsvTrackReplayRunner().clips(root, scene);

        Path frameRoot = scene ? root : root.getParent();

        HttpServer server = options.containsKey("serve-frames-port") ? serve(frameRoot,

                options.getOrDefault("frame-bind", "0.0.0.0"), Integer.parseInt(required(options, "serve-frames-port"))) : null;

        int framePort = Integer.parseInt(options.getOrDefault("serve-frames-port", "18090"));

        boolean published = false;

        try (var producer = producer(options.getOrDefault("bootstrap", BOOTSTRAP), "lz4")) {

            if (pace > 0) {
                producer.partitionsFor(IMAGE);
                producer.partitionsFor(RADAR);
            }
            long sequence = 0;

            var reader = new UsvTrackClipReader();

            var inflight = new ArrayDeque<Future<RecordMetadata>>();

            for (int clip = 0; clip < clips.size() && remaining > 0; clip++) {

                if (!slices.includes(clips.get(clip).getFileName().toString())) continue;

                var events = reader.read(clips.get(clip), null, scenario, run, faults, slices);
                var ordered = laneOrder(events);

                long replayStart = System.nanoTime(), firstUs = events.get(0).emittedAtUs();

                for (int i = 0; i < events.size(); i++) {

                    var event = events.get(i);

                    boolean end = i == events.size() - 1;

                    if (remaining == 0 && !end) {

                        var boundary = events.get(events.size() - 1).boundary();

                        var last = events.get(i - 1);

                        event = NavInputEvent.boundary(new ClipBoundaryEvent(scenario, run, boundary.clipId(),

                                last.eventTimeUs(), last.emittedAtUs(), ClipBoundaryEvent.Phase.END));

                        end = true;

                    }

                    if (event.frame() != null) {

                        remaining--;

                        ImageFrameEvent frame = event.frame();

                        String ref = frameUrl(frameRoot, frame.frameRef(), options.getOrDefault("frame-host", "192.168.225.53"),

                                server == null ? framePort : server.getAddress().getPort());

                        event = NavInputEvent.image(new ImageFrameEvent(scenario, run, frame.clipId(), frame.eventTimeUs(),

                                frame.emittedAtUs(), ref, frame.frameIndex()), event.simulateDetectionTimeout());

                    }

                    var envelope = JSON.createObjectNode().put("sequence", sequence++)

                            .put("last_clip", end && (remaining == 0 || clip == clips.size() - 1));

                    ObjectNode payload = JSON.valueToTree(event);

                    if (payload.get("frame") instanceof ObjectNode frame) frame.set("frame_ref", frame.remove("frameRef"));

                    if (event.frame() != null && ordered.image() || event.sweep() != null && ordered.radar())
                        envelope.put("ordered_lane", true);
                    if (event.frame() != null && ordered.uniqueImageTimes()) envelope.put("unique_image_times", true);
                    envelope.set("event", payload);

                    String body = envelope.toString();
                    String radarEnd = end ? envelope.deepCopy().put("radar_end", true).toString() : null;
                    if (pace > 0) {
                        long delayNs = (long) ((event.emittedAtUs() - firstUs) * 1000.0 / pace) - (System.nanoTime() - replayStart);
                        if (delayNs > 0) TimeUnit.NANOSECONDS.sleep(delayNs);
                    }
                    var record = new ProducerRecord<>(event.sweep() == null ? IMAGE : RADAR, key, body);
                    if (event.sweep() != null) {
                        // The Kafka payload keeps its JSON schema. This index skips the first parse of the point array.
                        int field = body.indexOf(RADAR_EVENT_FIELD);
                        if (field < 0) throw new IOException("Missing encoded radar event");
                        int eventOffset = field + RADAR_EVENT_FIELD.length();
                        record.headers().add(RADAR_EVENT_OFFSET, java.nio.ByteBuffer.allocate(Integer.BYTES).putInt(eventOffset).array());
                    }
                    inflight.add(producer.send(record));
                    // A per-topic end-of-clip marker follows all sweeps. The radar reader consumes
                    // it locally; only the image/control reader emits the authoritative END.
                    if (radarEnd != null) inflight.add(producer.send(new ProducerRecord<>(RADAR, key, radarEnd)));

                    if (inflight.size() >= 64) inflight.remove().get();

                    if (end) break;

                }

            }

            while (!inflight.isEmpty()) inflight.remove().get();

            published = true;

            System.out.printf("Published %,d events for %s%s%n", sequence, key,

                    server == null ? "" : "; frame HTTP stays active until process shutdown");

        } finally {

            if (!published && server != null) server.stop(0);

        }

        if (server != null) {

            Runtime.getRuntime().addShutdownHook(new Thread(() -> server.stop(0)));

            new CountDownLatch(1).await();

        }

    }



    static String frameUrl(Path root, String local, String host, int port) throws Exception {

        Path reference = Path.of(local);

        Path frame = (reference.isAbsolute() ? reference : root.resolve(reference)).toRealPath();

        if (!frame.startsWith(root)) throw new IllegalArgumentException("Frame outside replay root");

        return new URI("http", null, host, port, "/" + root.relativize(frame).toString().replace('\\', '/'),

                null, null).toASCIIString();

    }



    static HttpServer serve(Path root, String bind, int port) throws Exception {

        HttpServer server = HttpServer.create(new InetSocketAddress(bind, port), 32);

        server.createContext("/", exchange -> {

            try (exchange) {

                String method = exchange.getRequestMethod();

                if (!method.equals("GET") && !method.equals("HEAD")) {

                    exchange.sendResponseHeaders(405, -1);

                    return;

                }

                Path image;

                try {

                    image = root.resolve(exchange.getRequestURI().getPath().substring(1)).normalize().toRealPath();

                } catch (java.io.IOException | InvalidPathException e) {

                    exchange.sendResponseHeaders(404, -1);

                    return;

                }

                String name = image.getFileName().toString().toLowerCase(Locale.ROOT);

                if (!image.startsWith(root) || !Files.isRegularFile(image) || !(name.endsWith(".jpg") || name.endsWith(".jpeg"))) {

                    exchange.sendResponseHeaders(404, -1);

                    return;

                }

                exchange.getResponseHeaders().set("Content-Type", "image/jpeg");

                exchange.getResponseHeaders().set("Content-Length", Long.toString(Files.size(image)));

                exchange.sendResponseHeaders(200, method.equals("HEAD") ? -1 : Files.size(image));

                if (method.equals("GET")) Files.copy(image, exchange.getResponseBody());

            }

        });

        server.setExecutor(new ThreadPoolExecutor(8, 8, 0, TimeUnit.MILLISECONDS,

                new ArrayBlockingQueue<>(64), new ThreadPoolExecutor.CallerRunsPolicy()));

        server.start();

        return server;

    }

}

