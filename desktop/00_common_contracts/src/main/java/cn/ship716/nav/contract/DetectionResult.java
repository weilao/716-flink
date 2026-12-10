package cn.ship716.nav.contract;

import java.util.List;

public record DetectionResult(String scenarioId, String runId, long eventTimeUs, long emittedAtUs,
                              List<DetectionBox> boxes, double inferenceMs, String status, String backend,
                              Double httpLatencyMs, CameraMotionEstimate cameraMotion) implements java.io.Serializable {

    public DetectionResult { boxes = List.copyOf(boxes); }

    public DetectionResult(String scenarioId, String runId, long eventTimeUs, long emittedAtUs,
                           List<DetectionBox> boxes, double inferenceMs, String status, String backend,
                           Double httpLatencyMs) {
        this(scenarioId, runId, eventTimeUs, emittedAtUs, boxes, inferenceMs, status, backend,
                httpLatencyMs, null);
    }



    public DetectionResult(String scenarioId, String runId, long eventTimeUs, long emittedAtUs,

                           List<DetectionBox> boxes, double inferenceMs, String status, String backend) {

        this(scenarioId, runId, eventTimeUs, emittedAtUs, boxes, inferenceMs, status, backend, null);

    }



    public DetectionResult withHttpLatency(double latencyMs) {

        return new DetectionResult(scenarioId, runId, eventTimeUs, emittedAtUs, boxes, inferenceMs, status,

                backend, latencyMs, cameraMotion);

    }

    public DetectionResult withCameraMotion(CameraMotionEstimate estimate) {
        return new DetectionResult(scenarioId, runId, eventTimeUs, emittedAtUs, boxes, inferenceMs, status,
                backend, httpLatencyMs, estimate);
    }

}

