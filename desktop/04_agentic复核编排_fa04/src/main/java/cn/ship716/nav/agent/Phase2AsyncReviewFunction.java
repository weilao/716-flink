package cn.ship716.nav.agent;

import cn.ship716.nav.contract.AnomalyEvent;
import cn.ship716.nav.contract.FusionConfig;
import cn.ship716.nav.fusion.ReviewInput;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction;

/** The FA action consumes result events; remote I/O stays outside the action mailbox. */
public final class Phase2AsyncReviewFunction extends RichAsyncFunction<Tuple3<String, String, String>, Tuple3<String, String, String>> {
    private static final Set<String> FEEDBACK = Set.of("EXPIRE", "RECEIPT", "RESULT");
    private final FusionConfig config;
    private final String visualUrl, textUrl;
    private final boolean visualEnabled, textEnabled;
    private transient Phase2ReviewService service;
    private transient ExecutorService relinkWorker;
    private transient java.util.concurrent.ThreadPoolExecutor inspectionWorker;

    public Phase2AsyncReviewFunction(FusionConfig config, String visualUrl, String textUrl,
                                     boolean visualEnabled, boolean textEnabled) {
        this.config = config;
        this.visualUrl = visualUrl;
        this.textUrl = textUrl;
        this.visualEnabled = visualEnabled;
        this.textEnabled = textEnabled;
    }

    @Override public void open(OpenContext ignored) {
        service = new Phase2ReviewService(visualUrl, textUrl, visualEnabled, textEnabled);
        if (config.liveVisualChecks && visualEnabled && !textEnabled) {
            // Best-effort observations must never occupy a relink worker or
            // build an unbounded backlog behind a stalled GPU.
            inspectionWorker = new java.util.concurrent.ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS,
                    new java.util.concurrent.ArrayBlockingQueue<>(1), task -> {
                        var thread = new Thread(task, "fa04-vessel-check");
                        thread.setDaemon(true);
                        return thread;
                    });
        }
        if (!textEnabled) relinkWorker = Executors.newFixedThreadPool(config.slowConcurrency, task -> {
            var thread = new Thread(task, "fa04-relink");
            thread.setDaemon(true);
            return thread;
        });
    }

    @Override public void asyncInvoke(Tuple3<String, String, String> row,
                                      ResultFuture<Tuple3<String, String, String>> out) throws Exception {
        var envelope = NavigationReviewAgent.JSON.readTree(row.f2);
        var kind = envelope.path("kind").asText();
        if (FEEDBACK.contains(kind)) {
            out.complete(List.of(row));
            return;
        }
        var input = NavigationReviewAgent.JSON.readValue(envelope.path("body").asText(), ReviewInput.class);
        if (input.anomaly().type() == AnomalyEvent.Type.OCCLUSION_RELINK && textEnabled) {
            out.complete(List.of(row));
            return;
        }
        CompletableFuture<NavigationReviewAgent.Answer> review;
        if (config.liveVisualChecks && input.anomaly().detail() != null
                && input.anomaly().detail().startsWith("live_visual_")) {
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(Math.min(8_000, config.slowTimeoutMs));
            try {
                review = inspectionWorker == null
                        ? CompletableFuture.completedFuture(NavigationReviewAgent.fallback(input, "model_disabled"))
                        : CompletableFuture.supplyAsync(() -> NavigationReviewAgent.inspectVessel(
                                input, config, visualUrl, deadline), inspectionWorker);
            } catch (java.util.concurrent.RejectedExecutionException full) {
                review = CompletableFuture.completedFuture(NavigationReviewAgent.fallback(input, "inspection_busy"));
            }
        } else if (input.anomaly().type() == AnomalyEvent.Type.OCCLUSION_RELINK) {
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(config.slowTimeoutMs);
            review = CompletableFuture.supplyAsync(() -> System.nanoTime() >= deadline
                    ? NavigationReviewAgent.fallback(input, "slow_timeout")
                    : NavigationReviewAgent.evaluateDistributedRelink(input, config, visualUrl, visualEnabled, deadline),
                    relinkWorker);
        } else {
            review = service.submit(input);
        }
        review.whenComplete((answer, error) -> {
            try {
                var result = error == null ? answer : NavigationReviewAgent.fallback(input, "review_unavailable");
                out.complete(List.of(resultRow(row, result)));
            } catch (Exception failure) {
                out.completeExceptionally(failure);
            }
        });
    }

    @Override public void timeout(Tuple3<String, String, String> row,
                                  ResultFuture<Tuple3<String, String, String>> out) throws Exception {
        var envelope = NavigationReviewAgent.JSON.readTree(row.f2);
        if (FEEDBACK.contains(envelope.path("kind").asText())) {
            out.complete(List.of(row));
            return;
        }
        var input = NavigationReviewAgent.JSON.readValue(envelope.path("body").asText(), ReviewInput.class);
        if (input.anomaly().type() == AnomalyEvent.Type.OCCLUSION_RELINK && textEnabled) {
            out.complete(List.of(row));
            return;
        }
        out.complete(List.of(resultRow(row, NavigationReviewAgent.fallback(input, "async_transport_timeout"))));
    }

    private static Tuple3<String, String, String> resultRow(Tuple3<String, String, String> row,
                                                          NavigationReviewAgent.Answer result) throws Exception {
        var json = NavigationReviewAgent.JSON;
        return Tuple3.of(row.f0, row.f1, json.writeValueAsString(Map.of("kind", "PHASE2_ANSWER",
                "body", json.writeValueAsString(result))));
    }

    @Override public void close() {
        if (inspectionWorker != null) inspectionWorker.shutdownNow();
        if (relinkWorker != null) relinkWorker.shutdownNow();
        if (service != null) service.close();
    }
}
