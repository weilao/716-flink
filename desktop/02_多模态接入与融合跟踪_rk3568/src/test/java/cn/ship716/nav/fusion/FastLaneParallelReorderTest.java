package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.*;
import cn.ship716.nav.replay.ClipBoundaryEvent;
import cn.ship716.nav.replay.NavInputEvent;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpServer;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.OperatorStateStore;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.TimerService;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.junit.Test;

import java.lang.reflect.Proxy;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicIntegerArray;

import static org.junit.Assert.*;

public class FastLaneParallelReorderTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String SCENARIO = "scenario", RUN = "run", CLIP = "clip";
    private static final String UNUSED_URL = "http://127.0.0.1:1";
    private static final DetectionBox BOX = new DetectionBox(12, 20, 50, 55, 0.95, 3, "ship");
    private static final String ACK = ReviewBridge.ACK_PROBE + "{\"clip\":\"clip\",\"probe\":\"checkpoint-probe\"}";

    @Test public void parallelSubtasksDetectConcurrentlyAndPassThroughControlEvents() throws Exception {
        try (var nodes = new DetectionNodes(250, 250, 250)) {
            var workers = new ArrayList<ParallelDetectionFunction>();
            var executor = Executors.newFixedThreadPool(3);
            var ready = new CountDownLatch(3);
            var start = new CountDownLatch(1);
            var results = new ArrayList<Future<Tuple3<String, String, String>>>();
            try {
                for (int i = 0; i < 3; i++) {
                    var worker = new ParallelDetectionFunction(config(), nodes.urls, false, i);
                    workers.add(worker);
                    worker.open(null);
                    worker.map(enveloped(0, frame(0), false));
                    nodes.hits.set(i, 0);
                    var input = enveloped(i, frame(i + 1), false);
                    results.add(executor.submit(() -> {
                        ready.countDown();
                        if (!start.await(5, TimeUnit.SECONDS)) throw new AssertionError("Start gate timed out");
                        return worker.map(input);
                    }));
                }
                assertTrue(ready.await(5, TimeUnit.SECONDS));
                long started = System.nanoTime();
                start.countDown();
                var detected = new ArrayList<Tuple3<String, String, String>>();
                for (var result : results) detected.add(result.get(5, TimeUnit.SECONDS));
                long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
                assertTrue("Three parallel requests took " + elapsedMs + " ms", elapsedMs < 550);
                for (int i = 0; i < 3; i++) {
                    var envelope = FastLaneEnvelope.decode(JSON, detected.get(i).f2);
                    assertEquals(i, envelope.seq());
                    assertEquals("ok", envelope.detection().status());
                    assertEquals(List.of(BOX), envelope.detection().boxes());
                    assertEquals(1, nodes.hits.get(i));
                }
                var controls = List.of(row(ReviewBridge.TICK), row(ACK),
                        unwrapped(boundary(0, ClipBoundaryEvent.Phase.START)), unwrapped(radar(1)),
                        unwrapped(boundary(2, ClipBoundaryEvent.Phase.END)), enveloped(3, frame(3), true));
                for (var worker : workers) {
                    for (var control : controls) assertEquals(control, worker.map(control));
                }
                for (int i = 0; i < 3; i++) assertEquals(1, nodes.hits.get(i));
            } finally {
                start.countDown();
                executor.shutdownNow();
                for (var worker : workers) worker.close();
            }
        }
    }

    @Test public void outOfOrderEnvelopesMatchSequentialFusionOutput() throws Exception {
        var inputs = sequence(4, 2, true);
        var baseline = sequential(config(), inputs);
        assertContainsStreams(baseline);
        try (var reordered = new Harness(config(), new Bridge(), new HashMap<>(), false)) {
            for (int seq : new int[]{0, 2, 1, 5, 3, 4, 6, 7}) reordered.send(inputs.get(seq));
            assertEquals(baseline, reordered.rows);
        }
    }

    @Test public void checkpointRestoreMidReorderAckProbeGuardAndDuplicateSeqIdempotence() throws Exception {
        var inputs = sequence(2, 1, true);
        var state = new HashMap<String, List<?>>();
        var cfg = config();
        var firstBridge = new Bridge();
        var expectedAfterStart = new ArrayList<Tuple2<String, String>>();
        try (var baseline = new Harness(cfg, new Bridge(), new HashMap<>(), false)) {
            baseline.send(inputs.get(0));
            int startRows = baseline.rows.size();
            for (int seq = 1; seq < inputs.size(); seq++) baseline.send(inputs.get(seq));
            expectedAfterStart.addAll(baseline.rows.subList(startRows, baseline.rows.size()));
        }
        assertContainsStreams(expectedAfterStart);
        try (var first = new Harness(cfg, firstBridge, state, false)) {
            first.send(inputs.get(0));
            var startRows = List.copyOf(first.rows);
            for (int seq = 2; seq < inputs.size(); seq++) first.send(inputs.get(seq));
            first.send(row(ACK));
            assertEquals(startRows, first.rows);
            assertTrue(firstBridge.finished.isEmpty());
            assertTrue(firstBridge.confirmed.isEmpty());
            first.snapshot();
        }
        var restoredBridge = new Bridge();
        try (var restored = new Harness(cfg, restoredBridge, state, true)) {
            restored.send(inputs.get(2));
            assertTrue(restored.rows.isEmpty());
            assertTrue(restoredBridge.finished.isEmpty());
            restored.send(inputs.get(1));
            assertEquals(expectedAfterStart, restored.rows);
            assertEquals(List.of(Tuple3.of(SCENARIO, RUN, CLIP)), restoredBridge.finished);
            restored.send(inputs.get(0));
            restored.send(inputs.get(1));
            assertTrue(restoredBridge.confirmed.isEmpty());
            restored.send(row(ACK));
            assertEquals(expectedAfterStart, restored.rows);
            assertEquals(List.of(Tuple3.of(SCENARIO, RUN, CLIP)), restoredBridge.finished);
            assertEquals(List.of(List.of(SCENARIO, RUN, CLIP, "checkpoint-probe")), restoredBridge.confirmed);
        }
    }

    @Test public void earlySweepCanOpenOnceWhileDetectionIsPendingAndAcrossRestore() throws Exception {
        var cfg = config();
        var state = new HashMap<String, List<?>>();
        var start = enveloped(0, boundary(0, ClipBoundaryEvent.Phase.START), false);
        var waitingImage = enveloped(11, frame(6), true);
        var readySweep = enveloped(12, radar(6), false);
        String episode;
        try (var first = new Harness(cfg, new Bridge(), state, false, true)) {
            first.send(start);
            first.send(readySweep); // An unanchored sweep cannot start a physical episode.
            assertTrue(first.rows.stream().noneMatch(r -> r.f0.equals("fast") || r.f0.equals("risk")));
        }
        try (var first = new Harness(cfg, new Bridge(), state, false, true)) {
            first.send(start);
            for (int i = 1; i <= 5; i++) {
                var far = radar(i, 36, 28);
                first.send(enveloped(2L * i - 1, far, false));
                first.send(enveloped(2L * i, frame(i), true));
            }
            assertTrue(first.rows.stream().noneMatch(r -> r.f0.equals("fast") || r.f0.equals("risk")));
            first.send(readySweep);
            first.send(readySweep);
            var alerts = first.rows.stream().filter(r -> r.f0.equals("fast")).toList();
            assertEquals(1, alerts.size());
            episode = JSON.readTree(alerts.get(0).f1).path("alert").path("riskEpisodeId").asText();
            assertFalse(episode.isBlank());
            first.snapshot();
        }
        try (var restored = new Harness(cfg, new Bridge(), state, true, true)) {
            restored.send(readySweep);
            restored.send(waitingImage);
            restored.send(readySweep);
            assertTrue(restored.rows.stream().noneMatch(r -> r.f0.equals("fast") || r.f0.equals("risk")));
            restored.send(enveloped(13, frame(7), true));
            restored.send(enveloped(14, boundary(3_200_000, ClipBoundaryEvent.Phase.END), false));
            assertTrue(restored.rows.stream().filter(r -> r.f0.equals("tracks")).anyMatch(r -> r.f1.contains(episode)));
        }
    }

    @Test public void flinkMiniClusterParallelDetectionWithUnevenLatenciesMatchesBaseline() throws Exception {
        validateMiniClusterDetection(false);
    }

    @Test public void flinkMiniClusterBoundedAsyncDetectionPreservesOrderedFusion() throws Exception {
        validateMiniClusterDetection(true);
    }

    private void validateMiniClusterDetection(boolean async) throws Exception {
        var cfg = config();
        var baseline = sequential(cfg, sequence(9, 1, true));
        assertContainsStreams(baseline);
        try (var nodes = new DetectionNodes(120, 15, 60)) {
            var env = StreamExecutionEnvironment.createLocalEnvironment(4);
            var inputType = Types.<Tuple3<String, String, String>>TUPLE(Types.STRING, Types.STRING, Types.STRING);
            var outputType = Types.<Tuple2<String, String>>TUPLE(Types.STRING, Types.STRING);
            var source = env.fromData(sequence(9, 1, false), inputType).setParallelism(1).rebalance();
            var detector = new ParallelDetectionFunction.Async(cfg, nodes.urls, false);
            var detected = async ? org.apache.flink.streaming.api.datastream.AsyncDataStream.unorderedWait(source,
                    detector, detector.timeoutMs(), TimeUnit.MILLISECONDS, ParallelDetectionFunction.Async.MAX_IN_FLIGHT_PER_SUBTASK)
                    .returns(inputType).setParallelism(3)
                    : source.map(new ParallelDetectionFunction(cfg, nodes.urls, false), inputType).setParallelism(3);
            var fused = detected
                    .keyBy(r -> Tuple2.of(r.f0, r.f1), outputType)
                    .process(new FastLaneFusionFunction(cfg, nodes.urls, false), outputType).setParallelism(1);
            var actual = new ArrayList<Tuple2<String, String>>();
            try (var results = fused.executeAndCollect()) {
                while (results.hasNext()) actual.add(results.next());
            }
            assertNormalizedRowsEqual(baseline, actual);
            for (int i = 0; i < 3; i++) assertTrue("Endpoint " + i + " hits: " + nodes.hits.get(i), nodes.hits.get(i) >= 2);
            assertEquals(9, nodes.hits.get(0) + nodes.hits.get(1) + nodes.hits.get(2));
        }
    }

    @Test public void watermarkConvergesWithDelayedAndRepeatedFrames() throws Exception {
        var cfg = config();
        cfg.outOfOrderUs = 200_000;
        cfg.pairingWindowUs = 70_000;
        cfg.clearConsecutiveSweeps = 2;
        var inputs = new ArrayList<Tuple3<String, String, String>>();
        inputs.add(enveloped(0, boundary(0, ClipBoundaryEvent.Phase.START), false));
        for (int index = 1; index <= 13; index++) {
            var sweep = radar(index).sweep();
            double offset = Math.max(0, index - 4) * 2.0;
            double speed = offset == 0 ? 0 : 5;
            var points = sweep.points().stream().map(p -> new RadarPoint(p.eventTimeUs(), p.rangeM() + offset,
                    speed, speed, 0, 0, 50, 0, 0, 18, p.u(), p.v(), true)).toList();
            inputs.add(enveloped(inputs.size(), NavInputEvent.radar(new RadarSweepEvent(SCENARIO, RUN, CLIP,
                    sweep.eventTimeUs(), sweep.emittedAtUs(), points)), false));
            var image = frame(index).frame();
            var delayedImage = new ImageFrameEvent(SCENARIO, RUN, CLIP, image.eventTimeUs(),
                    image.emittedAtUs() + (index == 3 ? 150_000 : 0), image.frameRef(), image.frameIndex());
            inputs.add(enveloped(inputs.size(), NavInputEvent.image(delayedImage, false), true));
        }
        var end = enveloped(inputs.size(), boundary(5_600_000, ClipBoundaryEvent.Phase.END), false);
        var baseline = sequential(cfg, inputs);
        assertContainsStreams(baseline);
        var alarms = new ArrayList<JsonNode>();
        for (var row : baseline) {
            if ("fast".equals(row.f0) || "updates".equals(row.f0)) {
                var alert = JSON.readTree(row.f1).path("alert");
                if (!alert.isMissingNode() && !alert.isNull()) alarms.add(alert);
            }
        }
        assertEquals(1, baseline.stream().filter(row -> "fast".equals(row.f0)).count());
        var raised = alarms.get(0);
        assertTrue(raised.path("active").asBoolean());
        assertTrue(raised.path("entityVersion").asLong() > 0);
        var cleared = alarms.get(alarms.size() - 1);
        assertEquals("radar_clear", cleared.path("reason").asText());
        assertFalse(cleared.path("active").asBoolean());
        assertEquals(raised.path("alertId"), cleared.path("alertId"));
        assertEquals(raised.path("canonicalEntityId"), cleared.path("canonicalEntityId"));
        assertTrue(cleared.path("version").asLong() > raised.path("version").asLong());
        assertEquals(12, baseline.stream().filter(row -> "tracks".equals(row.f0)).count());

        var complete = new ArrayList<>(inputs);
        complete.add(end);
        var completeBaseline = sequential(cfg, complete);
        try (var reordered = new Harness(cfg, new Bridge(), new HashMap<>(), false)) {
            for (int seq : new int[]{0, 1, 2, 3, 4, 5}) reordered.send(inputs.get(seq));
            var beforeGap = List.copyOf(reordered.rows);
            for (int seq : new int[]{8, 7, 8, 4}) reordered.send(inputs.get(seq));
            assertEquals(beforeGap, reordered.rows);
            reordered.send(inputs.get(6));
            for (int seq = 9; seq < inputs.size(); seq++) reordered.send(inputs.get(seq));
            // Compare complete payloads before clip end can flush the last buffered frame.
            assertEquals(baseline, reordered.rows);
            for (int seq : new int[]{6, 8, 20, 26}) reordered.send(inputs.get(seq));
            assertEquals(baseline, reordered.rows);
            reordered.send(end);
            assertEquals(completeBaseline, reordered.rows);
        }
    }

    private static FusionConfig config() {
        var cfg = new FusionConfig();
        cfg.detectionTimeoutMs = 2000;
        cfg.outOfOrderUs = cfg.pairingWindowUs = 0;
        return cfg;
    }

    private static List<Tuple3<String, String, String>> sequence(int frames, int sweeps, boolean detected) throws Exception {
        var events = new ArrayList<NavInputEvent>();
        events.add(boundary(0, ClipBoundaryEvent.Phase.START));
        for (int i = 1; i <= frames; i++) {
            if (i <= sweeps) events.add(radar(i));
            events.add(frame(i));
        }
        events.add(boundary((frames + 1) * 400_000L, ClipBoundaryEvent.Phase.END));
        var inputs = new ArrayList<Tuple3<String, String, String>>();
        for (int i = 0; i < events.size(); i++) inputs.add(enveloped(i, events.get(i), detected));
        return inputs;
    }

    private static NavInputEvent boundary(long time, ClipBoundaryEvent.Phase phase) {
        return NavInputEvent.boundary(new ClipBoundaryEvent(SCENARIO, RUN, CLIP, time, time, phase));
    }

    private static NavInputEvent frame(int index) {
        long time = index * 400_000L;
        return NavInputEvent.image(new ImageFrameEvent(SCENARIO, RUN, CLIP, time, time, "frame.jpg", index), false);
    }

    private static NavInputEvent radar(int index) { return radar(index, 18, 28); }

    private static NavInputEvent radar(int index, double range, int pixel) {
        long time = index * 400_000L;
        var points = new ArrayList<RadarPoint>();
        for (int i = 0; i < 4; i++) {
            points.add(new RadarPoint(time, range + i * 0.1, -1, -1, 0, 0, 50, 0, 0, range, pixel + i, 37, true));
        }
        return NavInputEvent.radar(new RadarSweepEvent(SCENARIO, RUN, CLIP, time, time, points));
    }

    private static Tuple3<String, String, String> row(String payload) { return Tuple3.of(SCENARIO, RUN, payload); }

    private static Tuple3<String, String, String> unwrapped(NavInputEvent event) throws Exception {
        return row(JSON.writeValueAsString(event));
    }

    private static Tuple3<String, String, String> enveloped(long seq, NavInputEvent event, boolean detected) throws Exception {
        var detection = detected && event.frame() != null
                ? new DetectionResult(SCENARIO, RUN, event.eventTimeUs(), event.emittedAtUs(), List.of(BOX), 0, "ok", "mock")
                : null;
        return row(FastLaneEnvelope.encode(JSON, new FastLaneEnvelope(seq, event, detection)));
    }

    private static List<Tuple2<String, String>> sequential(FusionConfig cfg, List<Tuple3<String, String, String>> inputs)
            throws Exception {
        try (var harness = new Harness(cfg, new Bridge(), new HashMap<>(), false)) {
            for (var input : inputs) harness.send(input);
            return List.copyOf(harness.rows);
        }
    }

    private static void assertNormalizedRowsEqual(List<Tuple2<String, String>> baseline,
                                                  List<Tuple2<String, String>> actual) throws Exception {
        assertEquals("Row count", baseline.size(), actual.size());
        for (int i = 0; i < baseline.size(); i++) {
            var expectedRow = baseline.get(i);
            var actualRow = actual.get(i);
            assertEquals("Stream at row " + i, expectedRow.f0, actualRow.f0);
            var expectedNode = JSON.readTree(expectedRow.f1);
            var actualNode = JSON.readTree(actualRow.f1);
            if ("tracks".equals(actualRow.f0)) {
                var latency = actualNode.path("detectionHttpLatencyMs");
                assertTrue("Expected positive detectionHttpLatencyMs at row " + i,
                        latency.isNumber() && latency.doubleValue() > 0);
                ((ObjectNode) expectedNode).remove("detectionHttpLatencyMs");
                ((ObjectNode) actualNode).remove("detectionHttpLatencyMs");
            }
            assertEquals("Payload at row " + i, expectedNode, actualNode);
        }
    }

    private static void assertContainsStreams(List<Tuple2<String, String>> rows) {
        var streams = rows.stream().map(row -> row.f0).toList();
        assertTrue(streams.toString(), streams.containsAll(List.of("fast", "tracks")));
    }

    private static final class DetectionNodes implements AutoCloseable {
        final HttpServer[] servers = new HttpServer[3];
        final AtomicIntegerArray hits = new AtomicIntegerArray(3);
        final String urls;

        DetectionNodes(int... delaysMs) throws Exception {
            var endpoints = new ArrayList<String>();
            var response = ("{\"backend\":\"mock\",\"status\":\"ok\",\"boxes\":[{\"x1\":12,\"y1\":20,\"x2\":50,\"y2\":55,"
                    + "\"confidence\":0.95,\"class_id\":3,\"class_name\":\"ship\"}]}").getBytes(StandardCharsets.UTF_8);
            try {
                for (int i = 0; i < servers.length; i++) {
                    int node = i;
                    var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
                    servers[i] = server;
                    server.createContext("/detect", exchange -> {
                        try {
                            if (!"POST".equals(exchange.getRequestMethod())) {
                                exchange.sendResponseHeaders(405, -1);
                                return;
                            }
                            exchange.getRequestBody().readAllBytes();
                            hits.incrementAndGet(node);
                            Thread.sleep(delaysMs[node]);
                            exchange.sendResponseHeaders(200, response.length);
                            exchange.getResponseBody().write(response);
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                        } finally {
                            exchange.close();
                        }
                    });
                    server.start();
                    endpoints.add("http://127.0.0.1:" + server.getAddress().getPort());
                }
            } catch (Exception failure) {
                close();
                throw failure;
            }
            urls = String.join(",", endpoints);
        }

        @Override public void close() {
            for (var server : servers) if (server != null) server.stop(0);
        }
    }

    private static final class Harness implements AutoCloseable {
        final FastLaneFusionFunction function;
        final FastLaneFusionFunction.Context context;
        final List<Tuple2<String, String>> rows = new ArrayList<>();
        final Collector<Tuple2<String, String>> collector = new Collector<>() {
            @Override public void collect(Tuple2<String, String> row) { rows.add(row.copy()); }
            @Override public void close() {}
        };

        Harness(FusionConfig cfg, Bridge bridge, Map<String, List<?>> state, boolean restored) throws Exception {
            this(cfg, bridge, state, restored, false);
        }

        Harness(FusionConfig cfg, Bridge bridge, Map<String, List<?>> state, boolean restored, boolean radarPreview) throws Exception {
            function = new FastLaneFusionFunction(cfg, UNUSED_URL, false, bridge, false, radarPreview);
            var store = (OperatorStateStore) Proxy.newProxyInstance(OperatorStateStore.class.getClassLoader(),
                    new Class<?>[]{OperatorStateStore.class}, (proxy, method, args) -> {
                        String name = ((ListStateDescriptor<?>) args[0]).getName();
                        return Proxy.newProxyInstance(ListState.class.getClassLoader(), new Class<?>[]{ListState.class},
                                (p, m, a) -> switch (m.getName()) {
                                    case "get" -> state.getOrDefault(name, List.of());
                                    case "update" -> { state.put(name, List.copyOf((List<?>) a[0])); yield null; }
                                    default -> throw new UnsupportedOperationException(m.getName());
                                });
                    });
            function.initializeState(stub(FunctionInitializationContext.class,
                    Map.of("getOperatorStateStore", store, "isRestored", restored)));
            function.open(null);
            context = function.new Context() {
                @Override public Long timestamp() { return null; }
                @Override public TimerService timerService() { throw new UnsupportedOperationException(); }
                @Override public Tuple2<String, String> getCurrentKey() { return Tuple2.of(SCENARIO, RUN); }
                @Override public <X> void output(OutputTag<X> tag, X value) { fail("Unexpected side output: " + tag); }
            };
        }

        void send(Tuple3<String, String, String> input) throws Exception { function.processElement(input, context, collector); }
        void snapshot() throws Exception { function.snapshotState(stub(FunctionSnapshotContext.class, Map.of())); }
        @Override public void close() throws Exception { function.close(); }
    }

    private static <T> T stub(Class<T> type, Map<String, ?> returns) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, (proxy, method, args) -> {
            if (returns.containsKey(method.getName())) return returns.get(method.getName());
            throw new UnsupportedOperationException(method.getName());
        }));
    }

    private static final class Bridge implements ReviewBridge {
        final List<Tuple3<String, String, String>> finished = new ArrayList<>();
        final List<List<String>> confirmed = new ArrayList<>();

        @Override public boolean reviewsEnabled() { return false; }
        @Override public boolean admit(String scenario, String run, String attemptId) { return false; }
        @Override public void complete(String scenario, String run, String attemptId) {}
        @Override public boolean hasOutstanding(String scenario, String run) { return false; }
        @Override public String pollReviewResult(String scenario, String run) { return null; }
        @Override public boolean offerRevision(Submission submission) { return false; }
        @Override public Submission pollRevision(String scenario, String run) { return null; }
        @Override public void clipFinished(String scenario, String run, String clip) {
            finished.add(Tuple3.of(scenario, run, clip));
        }
        @Override public void confirmFinished(String scenario, String run, String clip, String probe) {
            confirmed.add(List.of(scenario, run, clip, probe));
        }
    }
}
