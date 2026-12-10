package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.FusionConfig;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction;
import java.util.List;
import java.util.concurrent.CompletableFuture;

public final class ParallelDetectionFunction extends RichMapFunction<Tuple3<String,String,String>, Tuple3<String,String,String>> {
    private final FusionConfig config; private final String detectUrl; private final boolean rawJpeg; private final Integer fixedSubtaskIndex;
    private transient ObjectMapper json; private transient HttpDetectionClient detector;
    public ParallelDetectionFunction(FusionConfig config, String detectUrl, boolean rawJpeg) { this(config, detectUrl, rawJpeg, null); }
    public ParallelDetectionFunction(FusionConfig config, String detectUrl, boolean rawJpeg, Integer fixedSubtaskIndex) {
        this.config=config; this.detectUrl=detectUrl; this.rawJpeg=rawJpeg; this.fixedSubtaskIndex=fixedSubtaskIndex;
    }
    @Override public void open(OpenContext context) {
        initialize(fixedSubtaskIndex == null ? getRuntimeContext().getTaskInfo().getIndexOfThisSubtask() : fixedSubtaskIndex);
    }

    private void initialize(int index) {
        json = new ObjectMapper();
        detector = new HttpDetectionClient(detectUrl, config, rawJpeg, index);
    }

    private CompletableFuture<Tuple3<String,String,String>> detect(Tuple3<String,String,String> row) throws Exception {
        if (!FastLaneEnvelope.isEnvelope(row.f2)) return CompletableFuture.completedFuture(row);
        var env = FastLaneEnvelope.decode(json, row.f2);
        if (env.event().frame() == null || env.detection() != null) return CompletableFuture.completedFuture(row);
        PipelineTiming.image("detection_start", env.event());
        return detector.detect(env.event().frame(), env.event().simulateDetectionTimeout()).thenApply(result -> {
            PipelineTiming.image("detection_result", env.event());
            try {
                return Tuple3.of(row.f0, row.f1, FastLaneEnvelope.encode(json, env.withDetection(result)));
            } catch (java.io.IOException e) {
                throw new java.util.concurrent.CompletionException(e);
            }
        });
    }

    @Override public Tuple3<String,String,String> map(Tuple3<String,String,String> row) throws Exception {
        return detect(row).get();
    }

    public static final class Async extends RichAsyncFunction<Tuple3<String,String,String>, Tuple3<String,String,String>> {
        public static final int MAX_IN_FLIGHT_PER_SUBTASK = 3;
        private final ParallelDetectionFunction delegate;

        public Async(FusionConfig config, String detectUrl, boolean rawJpeg) {
            delegate = new ParallelDetectionFunction(config, detectUrl, rawJpeg);
        }

        public long timeoutMs() {
            // One attempt per distinct endpoint plus one optional request for the frame body.
            int requests = delegate.detectUrl.split(",", -1).length + (delegate.rawJpeg ? 1 : 0);
            return (long) requests * delegate.config.detectionTimeoutMs + 250;
        }

        @Override public void open(OpenContext context) {
            delegate.initialize(getRuntimeContext().getTaskInfo().getIndexOfThisSubtask());
            delegate.detector.primePrimaryConnection();
        }

        @Override public void asyncInvoke(Tuple3<String,String,String> row,
                                          ResultFuture<Tuple3<String,String,String>> out) throws Exception {
            delegate.detect(row).whenComplete((result, failure) -> {
                if (failure == null) out.complete(List.of(result));
                else out.completeExceptionally(failure);
            });
        }

        @Override public void timeout(Tuple3<String,String,String> row,
                                       ResultFuture<Tuple3<String,String,String>> out) throws Exception {
            if (!FastLaneEnvelope.isEnvelope(row.f2)) { out.complete(List.of(row)); return; }
            var env = FastLaneEnvelope.decode(delegate.json, row.f2);
            if (env.event().frame() == null || env.detection() != null) { out.complete(List.of(row)); return; }
            var missing = HttpDetectionClient.missing(env.event().frame(), "timeout");
            out.complete(List.of(Tuple3.of(row.f0, row.f1, FastLaneEnvelope.encode(delegate.json, env.withDetection(missing)))));
        }
    }
}
