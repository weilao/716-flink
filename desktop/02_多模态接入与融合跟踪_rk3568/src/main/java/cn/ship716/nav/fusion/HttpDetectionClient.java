package cn.ship716.nav.fusion;



import cn.ship716.nav.contract.DetectionBox;
import cn.ship716.nav.contract.CameraMotionEstimate;

import cn.ship716.nav.contract.DetectionResult;

import cn.ship716.nav.contract.FusionConfig;

import cn.ship716.nav.contract.ImageFrameEvent;

import com.fasterxml.jackson.databind.JsonNode;

import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;

import java.net.URI;

import java.net.http.HttpClient;

import java.net.http.HttpRequest;

import java.net.http.HttpResponse;

import java.nio.file.Path;

import java.time.Duration;

import java.util.ArrayList;

import java.util.List;

import java.util.concurrent.CompletableFuture;

import java.util.concurrent.CompletionException;

import java.util.concurrent.TimeoutException;

import java.util.concurrent.TimeUnit;

import java.util.concurrent.atomic.AtomicInteger;

import java.util.function.LongSupplier;

import java.util.logging.Logger;



public final class HttpDetectionClient {

    private static final ObjectMapper JSON = new ObjectMapper();

    private static final Logger LOG = Logger.getLogger(HttpDetectionClient.class.getName());

    private final HttpClient client;

    private final List<URI> endpoints;

    private final List<EndpointCircuit> circuits;

    private final LongSupplier nanoTime;

    private final AtomicInteger nextEndpoint = new AtomicInteger();

    private final int fixedPrimaryIndex;

    private final Duration timeout;

    private final double confidence;

    private final boolean rawJpeg;



    public HttpDetectionClient(URI baseUri, FusionConfig config, boolean rawJpeg) {

        this(baseUri.toString(), config, rawJpeg);

    }



    public HttpDetectionClient(String urls, FusionConfig config, boolean rawJpeg) {

        this(urls, config, rawJpeg, (Integer) null);

    }



    public HttpDetectionClient(String urls, FusionConfig config, boolean rawJpeg, int primaryEndpointIndex) {

        this(urls, config, rawJpeg, Integer.valueOf(primaryEndpointIndex));

    }



    private HttpDetectionClient(String urls, FusionConfig config, boolean rawJpeg, Integer primaryEndpointIndex) {

        this(urls, config, rawJpeg, primaryEndpointIndex == null ? -1 : primaryEndpointIndex, System::nanoTime);

    }



    HttpDetectionClient(String urls, FusionConfig config, boolean rawJpeg, int primaryEndpointIndex, LongSupplier nanoTime) {

        this.fixedPrimaryIndex = primaryEndpointIndex;

        this.nanoTime = nanoTime;

        this.endpoints = java.util.Arrays.stream(urls.split(",", -1)).map(String::strip).map(URI::create)

                .map(uri -> uri.resolve("/detect")).distinct().toList();

        if (endpoints.isEmpty() || endpoints.stream().anyMatch(uri -> uri.getHost() == null

                || !("http".equals(uri.getScheme()) || "https".equals(uri.getScheme())))) {

            throw new IllegalArgumentException("Expected one or more HTTP detection endpoints");

        }

        this.circuits = endpoints.stream().map(ignored -> new EndpointCircuit()).toList();

        this.timeout = Duration.ofMillis(config.detectionTimeoutMs);

        this.confidence = config.detectionConfidence;

        this.rawJpeg = rawJpeg;

        this.client = HttpClient.newBuilder().connectTimeout(timeout).version(HttpClient.Version.HTTP_1_1).build();

    }



    void primePrimaryConnection() {
        int index = fixedPrimaryIndex < 0 ? 0 : Math.floorMod(fixedPrimaryIndex, endpoints.size());
        var health = HttpRequest.newBuilder(endpoints.get(index).resolve("/health")).timeout(timeout).GET().build();
        send(health).handle((response, failure) -> null).join();
    }

    public CompletableFuture<DetectionResult> detect(ImageFrameEvent frame, boolean simulateTimeout) {

        if (simulateTimeout) return CompletableFuture.completedFuture(missing(frame, "timeout"));

        int start = fixedPrimaryIndex >= 0 ? Math.floorMod(fixedPrimaryIndex, endpoints.size())

                : nextEndpoint.getAndUpdate(index -> (index + 1) % endpoints.size());

        long started = System.nanoTime();
        if (endpoints.size() == 1) {
            return prepareBody(frame).thenCompose(body -> sendDetection(frame, body, endpoints.get(0)))
                    .exceptionally(error -> failure(frame, error)).thenApply(result -> result.withHttpLatency(elapsedMs(started)));
        }

        return prepareBody(frame).thenCompose(body -> attempt(frame, body, start, endpoints.size(), 0, started, null))

                .exceptionally(error -> failure(frame, error).withHttpLatency(elapsedMs(started)));

    }



    private CompletableFuture<HttpRequest.BodyPublisher> prepareBody(ImageFrameEvent frame) {

        try {

            if (!rawJpeg) {

                var payload = JSON.createObjectNode().put("frame_ref", frame.frameRef())

                        .put("frame_index", frame.frameIndex()).put("event_time_us", frame.eventTimeUs())

                        .put("run_id", frame.runId());

                return CompletableFuture.completedFuture(HttpRequest.BodyPublishers.ofByteArray(JSON.writeValueAsBytes(payload)));

            }

            if (!frame.frameRef().startsWith("http://") && !frame.frameRef().startsWith("https://")) {

                return CompletableFuture.completedFuture(HttpRequest.BodyPublishers.ofFile(Path.of(frame.frameRef())));

            }

            var fetch = HttpRequest.newBuilder(URI.create(frame.frameRef())).timeout(timeout)

                    .header("Accept", "image/jpeg").GET().build();

            return send(fetch).thenCompose(image -> image.statusCode() == 200 && image.body().length > 0

                    ? CompletableFuture.completedFuture(HttpRequest.BodyPublishers.ofByteArray(image.body()))

                    : CompletableFuture.failedFuture(new IOException("Frame HTTP " + image.statusCode())));

        } catch (IOException | IllegalArgumentException ex) {

            return CompletableFuture.failedFuture(ex);

        }

    }



    private CompletableFuture<DetectionResult> attempt(ImageFrameEvent frame, HttpRequest.BodyPublisher body,

                                                         int index, int remaining, int attempts, long started,

                                                         DetectionResult previous) {

        while (remaining > 0) {

            int current = index;

            index = (index + 1) % endpoints.size();

            remaining--;

            var circuit = circuits.get(current);

            long permit = circuit.acquire(nanoTime.getAsLong());

            if (permit < 0) continue;

            int nextIndex = index;

            int unvisited = remaining;

            int count = attempts + 1;

            URI endpoint = endpoints.get(current);

            return sendDetection(frame, body, endpoint).thenCompose(result -> {

                boolean success = "ok".equals(result.status()) || "cached".equals(result.status());

                if (circuit.complete(permit, nanoTime.getAsLong(), success, "timeout".equals(result.status()))) {

                    LOG.warning("detection circuit open endpoint=" + endpoint + " status=" + result.status());

                }

                if (!success) return attempt(frame, body, nextIndex, unvisited, count, started, result);

                String message = "detection endpoint=" + endpoint + " attempts=" + count

                        + " status=" + result.status() + " elapsed_ms=" + elapsedMs(started);

                if (count > 1) LOG.info(message);

                else LOG.fine(message);

                return CompletableFuture.completedFuture(result.withHttpLatency(elapsedMs(started)));

            });

        }

        var result = previous == null ? missing(frame, "circuit_open") : previous;

        return CompletableFuture.completedFuture(result.withHttpLatency(elapsedMs(started)));

    }



    private CompletableFuture<DetectionResult> sendDetection(ImageFrameEvent frame, HttpRequest.BodyPublisher body,

                                                                URI endpoint) {

        var request = HttpRequest.newBuilder(endpoint).timeout(timeout)

                .header("Accept", "application/json")

                .header("Content-Type", rawJpeg ? "image/jpeg" : "application/json");

        if (rawJpeg) {

            request.header("X-Frame-Index", Integer.toString(frame.frameIndex()))

                    .header("X-Frame-Ref", java.net.URLEncoder.encode(frame.frameRef(), java.nio.charset.StandardCharsets.UTF_8))

                    .header("X-Event-Time-Us", Long.toString(frame.eventTimeUs()))

                    .header("X-Run-Id", frame.runId());

        }

        return send(request.POST(body).build()).handle((response, error) -> error == null

                ? parse(frame, response) : failure(frame, error));

    }



    private static final class EndpointCircuit {

        private static final long INITIAL_BACKOFF = TimeUnit.SECONDS.toNanos(5);

        private static final long MAX_BACKOFF = TimeUnit.SECONDS.toNanos(30);

        private long generation;

        private long openedAt;

        private long cooldown;

        private int failures;

        private boolean probeInFlight;



        synchronized long acquire(long now) {

            if (cooldown == 0) return generation;

            if (probeInFlight || now - openedAt < cooldown) return -1;

            probeInFlight = true;

            return generation;

        }



        synchronized boolean complete(long permit, long now, boolean success, boolean timeout) {

            // Late completions from requests sent before opening cannot close the circuit.

            if (permit != generation) return false;

            if (success) {

                cooldown = 0;

                failures = 0;

                probeInFlight = false;

                return false;

            }

            if (++failures < 2 && !timeout && !probeInFlight) return false;

            openedAt = now;

            cooldown = cooldown == 0 ? INITIAL_BACKOFF : Math.min(MAX_BACKOFF, cooldown * 2);

            probeInFlight = false;

            generation++;

            return true;

        }

    }



    private CompletableFuture<HttpResponse<byte[]>> send(HttpRequest request) {

        var response = client.sendAsync(request, HttpResponse.BodyHandlers.ofByteArray());

        // The request timeout can end at the response headers. Bound full body receipt as well.

        var deadline = response.thenApply(result -> result).orTimeout(timeout.toMillis(), TimeUnit.MILLISECONDS);

        return deadline.whenComplete((result, error) -> {

            if (error != null) response.cancel(true);

        });

    }



    private static DetectionResult failure(ImageFrameEvent frame, Throwable error) {

        Throwable cause = error;

        while (cause instanceof CompletionException && cause.getCause() != null) cause = cause.getCause();

        return missing(frame, cause instanceof TimeoutException || cause instanceof java.net.http.HttpTimeoutException

                ? "timeout" : "unavailable");

    }



    private static double elapsedMs(long started) {

        return (System.nanoTime() - started) / 1_000_000.0;

    }



    private DetectionResult parse(ImageFrameEvent frame, HttpResponse<byte[]> response) {

        if (response.statusCode() < 200 || response.statusCode() >= 300) return missing(frame, "http_" + response.statusCode());

        try {

            JsonNode body = JSON.readTree(response.body());

            String status = body.path("status").asText("invalid_response");

            JsonNode detections = body.path("boxes");

            if (!detections.isArray()) return missing(frame, "invalid_response");

            List<DetectionBox> boxes = new ArrayList<>();

            if ("ok".equals(status) || "cached".equals(status)) {

                for (JsonNode box : detections) {

                    double x1 = box.path("x1").asDouble(Double.NaN);

                    double y1 = box.path("y1").asDouble(Double.NaN);

                    double x2 = box.path("x2").asDouble(Double.NaN);

                    double y2 = box.path("y2").asDouble(Double.NaN);

                    double score = box.path("confidence").asDouble(Double.NaN);

                    if (Double.isFinite(x1) && Double.isFinite(y1) && Double.isFinite(x2) && Double.isFinite(y2)

                            && x2 > x1 && y2 > y1 && score >= confidence && score <= 1) {

                        boxes.add(new DetectionBox(x1, y1, x2, y2, score, box.path("class_id").asInt(-1),

                                box.path("class_name").asText("unknown")));

                    }

                }

            }

            CameraMotionEstimate cameraMotion = null;
            JsonNode motion = body.path("camera_motion");
            if (motion.isObject()) {
                cameraMotion = new CameraMotionEstimate(motion.path("dx_px").asDouble(0),
                        motion.path("dy_px").asDouble(0), motion.path("confidence").asDouble(0),
                        motion.path("inlier_fraction").asDouble(0), motion.path("residual_px").asDouble(Double.POSITIVE_INFINITY),
                        motion.path("image_width").asInt(0), motion.path("image_height").asInt(0),
                        motion.path("previous_frame_index").asInt(0));
            }
            return new DetectionResult(frame.scenarioId(), frame.runId(), frame.eventTimeUs(), frame.emittedAtUs(),
                    boxes, body.path("inference_ms").asDouble(0), status, body.path("backend").asText("http"),
                    null, cameraMotion);

        } catch (IOException | RuntimeException ex) {

            return missing(frame, "invalid_response");

        }

    }



    public static DetectionResult missing(ImageFrameEvent frame, String status) {

        return new DetectionResult(frame.scenarioId(), frame.runId(), frame.eventTimeUs(), frame.emittedAtUs(),

                List.of(), 0, status, "http");

    }

}
