package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.*;
import cn.ship716.nav.replay.NavInputEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import org.junit.*;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.stream.IntStream;
import java.util.stream.Collectors;

import static org.junit.Assert.*;

public class HttpDetectionClientTest {
    private final HttpServer[] nodes = new HttpServer[3];
    private final AtomicIntegerArray calls = new AtomicIntegerArray(3);
    private final AtomicIntegerArray errors = new AtomicIntegerArray(3);
    private HttpDetectionClient client;

    @Before public void startNodes() throws Exception {
        for (int i = 0; i < nodes.length; i++) {
            int node = i;
            nodes[i] = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            nodes[i].createContext("/detect", exchange -> {
                try {
                    exchange.getRequestBody().readAllBytes();
                    calls.incrementAndGet(node);
                    var json = ("{\"backend\":\"node-" + node + "\",\"status\":\"ok\",\"boxes\":["
                            + "{\"x1\":12,\"y1\":20,\"x2\":50,\"y2\":55,\"confidence\":0.95,"
                            + "\"class_id\":3,\"class_name\":\"ship\"}]}").getBytes(StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(errors.get(node) == 0 ? 200 : 500, json.length);
                    exchange.getResponseBody().write(json);
                } finally { exchange.close(); }
            });
            nodes[i].start();
        }
        String urls = IntStream.range(0, 3).mapToObj(i -> "http://127.0.0.1:" + nodes[i].getAddress().getPort())
                .collect(Collectors.joining(", "));
        var config = new FusionConfig();
        config.detectionTimeoutMs = 2000;
        client = new HttpDetectionClient(urls, config, false);
    }

    @After public void stopNodes() {
        for (var node : nodes) if (node != null) node.stop(0);
    }

    @Test public void threeHealthyNodesAreUsedInRoundRobinOrder() throws Exception {
        for (int i = 0; i < 6; i++) detectOn(i % 3, i);
        assertEquals(2, calls.get(0));
        assertEquals(2, calls.get(1));
        assertEquals(2, calls.get(2));
    }

    @Test public void server500FallsThroughToNextHealthyNode() throws Exception {
        errors.set(0, 1);
        detectOn(1, 0);
        assertEquals(1, calls.get(0));
        assertEquals(1, calls.get(1));
        assertEquals(0, calls.get(2));
        detectOn(1, 1); // Retrying does not advance the next request's round-robin slot.
        detectOn(2, 2);
    }

    @Test public void stoppedServerFallsThroughToNextHealthyNode() throws Exception {
        detectOn(0, 0);
        nodes[1].stop(0);
        nodes[1] = null;
        detectOn(2, 1);
        assertEquals(0, calls.get(1));
        assertEquals(1, calls.get(2));
    }

    @Test public void malformedEndpointListDoesNotSilentlyDropATrailingNode() {
        assertThrows(IllegalArgumentException.class,
                () -> new HttpDetectionClient("http://127.0.0.1:1,", new FusionConfig(), false));
    }

    @Test public void fixedPrimaryIndexesHitTheirOwnNodeAndFailOverWithoutAdvancing() throws Exception {
        String urls = IntStream.range(0, 3).mapToObj(i -> "http://127.0.0.1:" + nodes[i].getAddress().getPort())
                .collect(Collectors.joining(","));
        var config = new FusionConfig(); config.detectionTimeoutMs = 1000;
        for (int primary = 0; primary < 3; primary++) {
            var pinned = new HttpDetectionClient(urls, config, false, primary);
            assertEquals("node-" + primary, pinned.detect(frame(primary), false).get(5, TimeUnit.SECONDS).backend());
            assertEquals("node-" + primary, pinned.detect(frame(primary + 10), false).get(5, TimeUnit.SECONDS).backend());
            errors.set(primary, 1);
            int fallback = (primary + 1) % 3;
            assertEquals("node-" + fallback, pinned.detect(frame(primary + 20), false).get(5, TimeUnit.SECONDS).backend());
            errors.set(primary, 0);
        }
    }

    @Test public void timingOutInferenceOpensCircuitUntilOneRealProbeRecovers() throws Exception {
        var faulty = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var callsToFaulty = new java.util.concurrent.atomic.AtomicInteger();
        var now = new java.util.concurrent.atomic.AtomicLong();
        var releaseTimeout = new CountDownLatch(1);
        var probeStarted = new CountDownLatch(1);
        var releaseProbe = new CountDownLatch(1);
        faulty.createContext("/health", exchange -> { exchange.sendResponseHeaders(200, -1); exchange.close(); });
        faulty.createContext("/detect", exchange -> {
            try {
                int calls = callsToFaulty.incrementAndGet();
                exchange.getRequestBody().readAllBytes();
                if (calls == 1) { releaseTimeout.await(5, TimeUnit.SECONDS); return; }
                if (calls == 2) {
                    probeStarted.countDown();
                    releaseProbe.await(5, TimeUnit.SECONDS);
                }
                byte[] data = "{\"status\":\"ok\",\"backend\":\"recovered\",\"boxes\":[]}".getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, data.length);
                exchange.getResponseBody().write(data);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally { exchange.close(); }
        });
        faulty.start();
        try {
            var cfg = new FusionConfig();
            cfg.detectionTimeoutMs = 800;
            var fallback = new HttpDetectionClient("http://127.0.0.1:" + faulty.getAddress().getPort()
                    + ",http://127.0.0.1:" + nodes[1].getAddress().getPort(), cfg, false, 0, now::get);
            assertEquals("node-1", fallback.detect(frame(1), false).get(5, TimeUnit.SECONDS).backend());
            releaseTimeout.countDown();
            for (int index = 2; index < 12; index++)
                assertEquals("node-1", fallback.detect(frame(index), false).get(5, TimeUnit.SECONDS).backend());
            assertEquals(1, callsToFaulty.get());
            now.set(TimeUnit.SECONDS.toNanos(5));
            var probe = fallback.detect(frame(12), false);
            assertTrue(probeStarted.await(5, TimeUnit.SECONDS));
            var bypass = fallback.detect(frame(13), false);
            releaseProbe.countDown();
            assertEquals("node-1", bypass.get(5, TimeUnit.SECONDS).backend());
            assertEquals("recovered", probe.get(5, TimeUnit.SECONDS).backend());
            assertEquals("recovered", fallback.detect(frame(14), false).get(5, TimeUnit.SECONDS).backend());
            assertEquals(3, callsToFaulty.get());
        } finally {
            releaseTimeout.countDown();
            releaseProbe.countDown();
            faulty.stop(0);
        }
    }

    @Test public void realHttpTimeoutAndEmptyDetectionLeaveRadarTrackingAndAlertIntact() throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var requestStarted = new CountDownLatch(1);
        var releaseTimedOutRequest = new CountDownLatch(1);
        var json = new ObjectMapper();
        server.createContext("/detect", exchange -> {
            try {
                int index = json.readTree(exchange.getRequestBody()).path("frame_index").asInt();
                if (index == 6) {
                    requestStarted.countDown();
                    releaseTimedOutRequest.await(10, TimeUnit.SECONDS);
                    return;
                }
                String boxes = index == 5 ? "[]" : "[{\"x1\":12,\"y1\":20,\"x2\":50,\"y2\":55,"
                        + "\"confidence\":0.95,\"class_id\":3,\"class_name\":\"ship\"}]";
                var body = ("{\"status\":\"ok\",\"boxes\":" + boxes + "}").getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(index == 7 ? 500 : 200, body.length);
                exchange.getResponseBody().write(body);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                exchange.close();
            }
        });
        var config = new FusionConfig();
        config.detectionTimeoutMs = 1_500;
        config.outOfOrderUs = config.pairingWindowUs = 0;
        var engine = new FusionEngine(config, "scenario", "run", "http-cycle", 0);
        var frames = new ArrayList<FrameTracks>();
        var urgent = new ArrayList<FastSinkEvent>();
        var updates = new ArrayList<SlowSinkEvent>();
        var anomalies = new ArrayList<AnomalyEvent>();
        var outputs = new FusionEngine.Outputs() {
            public void tracks(FrameTracks frame) { frames.add(frame); }
            public void urgent(FastSinkEvent alert) { urgent.add(alert); }
            public void update(SlowSinkEvent update) { updates.add(update); }
            public void anomaly(AnomalyEvent anomaly) { anomalies.add(anomaly); }
        };
        server.start();
        try {
            var local = new HttpDetectionClient("http://127.0.0.1:" + server.getAddress().getPort(), config, false);
            for (int index = 1; index <= 4; index++) {
                var image = cycleFrame(index);
                var detection = local.detect(image, false).get(5, TimeUnit.SECONDS);
                assertEquals("ok", detection.status());
                assertEquals(1, detection.boxes().size());
                fuseCycle(engine, outputs, image, detection);
            }
            var confirmed = frames.get(3).tracks().get(0).track();
            assertEquals(ModalityState.BIMODAL_CONFIRMED, confirmed.modalityState());
            assertEquals(1, urgent.size());
            var opened = urgent.get(0).alert();
            assertTrue(opened.active());
            assertEquals(confirmed.canonicalEntityId(), opened.canonicalEntityId());

            var emptyImage = cycleFrame(5);
            var empty = local.detect(emptyImage, false).get(5, TimeUnit.SECONDS);
            assertEquals("ok", empty.status());
            assertTrue(empty.boxes().isEmpty());
            var timedImage = cycleFrame(6);
            var pending = local.detect(timedImage, false);
            assertTrue(requestStarted.await(5, TimeUnit.SECONDS));
            assertFalse(pending.isDone());
            fuseCycle(engine, outputs, emptyImage, empty);
            engine.accept(cycleRadar(timedImage), null, outputs);
            assertEquals(5, frames.size());
            assertEquals(emptyImage.eventTimeUs(), frames.get(4).radarSweepTimeUs().longValue());
            assertFalse("Radar-backed tracking should advance while HTTP is in flight", pending.isDone());

            var timedOut = pending.get(5, TimeUnit.SECONDS);
            assertEquals("timeout", timedOut.status());
            assertTrue(timedOut.boxes().isEmpty());
            engine.accept(NavInputEvent.image(timedImage, false), timedOut, outputs);
            releaseTimedOutRequest.countDown();
            for (int index = 7; index <= 9; index++) {
                var image = cycleFrame(index);
                var detection = local.detect(image, false).get(5, TimeUnit.SECONDS);
                assertEquals(index == 7 ? "http_500" : "ok", detection.status());
                assertEquals(index == 7 ? 0 : 1, detection.boxes().size());
                fuseCycle(engine, outputs, image, detection);
            }
            assertEquals(9, frames.size());
            var cycle = frames.subList(4, 9);
            assertEquals(List.of("ok", "timeout", "http_500", "ok", "ok"),
                    cycle.stream().map(FrameTracks::detectionStatus).toList());
            assertEquals(List.of(FrameTracks.SensorStatus.AVAILABLE, FrameTracks.SensorStatus.UNAVAILABLE,
                            FrameTracks.SensorStatus.UNAVAILABLE, FrameTracks.SensorStatus.AVAILABLE,
                            FrameTracks.SensorStatus.AVAILABLE),
                    cycle.stream().map(FrameTracks::visionStatus).toList());
            for (var frame : cycle) {
                assertEquals(frame.eventTimeUs(), frame.radarSweepTimeUs().longValue());
                assertEquals(FrameTracks.SensorStatus.AVAILABLE, frame.radarStatus());
                assertEquals(1, frame.tracks().size());
                var observation = frame.tracks().get(0);
                var track = observation.track();
                assertEquals("valid", observation.radarStatus());
                assertEquals(confirmed.targetId(), track.targetId());
                assertEquals(confirmed.canonicalEntityId(), track.canonicalEntityId());
                assertEquals(confirmed.entityVersion(), track.entityVersion());
                assertEquals(frame.eventTimeUs(), track.lastRadarUs().longValue());
                assertEquals(17.0, track.rangeM(), 0.5);
                assertTrue(EvidenceRingBuffer.nodeCache().read(engine.evidenceKey(), track.targetId(), frame.eventTimeUs())
                        .stream().anyMatch(e -> e.track().eventTimeUs() == frame.eventTimeUs() && e.activeRedAlert()));
            }
            for (var frame : frames.subList(5, 7)) {
                var observation = frame.tracks().get(0);
                assertEquals(ModalityState.RADAR_SUSTAINED, observation.track().modalityState());
                assertNull(observation.bbox());
                assertEquals(confirmed.lastVisionUs(), observation.track().lastVisionUs());
            }
            var recovered = frames.get(8).tracks().get(0);
            assertNotNull(recovered.bbox());
            assertEquals(ModalityState.BIMODAL_CONFIRMED, recovered.track().modalityState());
            assertEquals(1, urgent.size());
            assertTrue(updates.stream().filter(update -> update.alert() != null).allMatch(update ->
                    update.alert().active() && opened.alertId().equals(update.alert().alertId())));
            assertTrue(anomalies.stream().noneMatch(a -> a.eventTimeUs() == emptyImage.eventTimeUs()
                    && a.detail() != null && a.detail().contains("detection_")));
        } finally {
            releaseTimedOutRequest.countDown();
            server.stop(0);
            EvidenceRingBuffer.nodeCache().clear(engine.evidenceKey());
        }
    }

    private static ImageFrameEvent cycleFrame(int index) {
        long time = index * 400_000L;
        return new ImageFrameEvent("scenario", "run", "http-cycle", time, time, "frame.jpg", index);
    }

    private static NavInputEvent cycleRadar(ImageFrameEvent frame) {
        long time = frame.eventTimeUs();
        var points = List.of(
                new RadarPoint(time, 16.9, 0, 0, 0, 0, 20, 0, 0, 0, 28, 37, true),
                new RadarPoint(time, 17.0, 0, 0, 0, 0, 20, 0, 0, 0, 30, 37, true),
                new RadarPoint(time, 17.1, 0, 0, 0, 0, 20, 0, 0, 0, 32, 37, true));
        return NavInputEvent.radar(new RadarSweepEvent(frame.scenarioId(), frame.runId(), frame.clipId(), time, time, points));
    }

    private static void fuseCycle(FusionEngine engine, FusionEngine.Outputs outputs, ImageFrameEvent frame,
                                  DetectionResult detection) throws Exception {
        engine.accept(cycleRadar(frame), null, outputs);
        engine.accept(NavInputEvent.image(frame, false), detection, outputs);
    }

    private ImageFrameEvent frame(int index) {
        return new ImageFrameEvent("scenario", "run", "clip", index + 1, index + 1, "frame.jpg", index);
    }

    private void detectOn(int node, int frameIndex) throws Exception {
        var frame = new ImageFrameEvent("scenario", "run", "clip", frameIndex + 1, frameIndex + 1, "frame.jpg", frameIndex);
        var result = client.detect(frame, false).get(8, TimeUnit.SECONDS);
        assertEquals("ok", result.status());
        assertEquals("node-" + node, result.backend());
        assertEquals(frame.eventTimeUs(), result.eventTimeUs());
        assertEquals(1, result.boxes().size());
        assertEquals(3, result.boxes().get(0).classId());
        assertNotNull(result.httpLatencyMs());
    }
}