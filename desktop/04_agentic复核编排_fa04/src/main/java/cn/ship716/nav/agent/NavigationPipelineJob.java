package cn.ship716.nav.agent;



import cn.ship716.nav.contract.*;

import cn.ship716.nav.fusion.*;

import cn.ship716.nav.replay.*;

import com.fasterxml.jackson.databind.JsonNode;

import com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.flink.agents.api.AgentsExecutionEnvironment;

import org.apache.flink.api.common.RuntimeExecutionMode;

import org.apache.flink.api.common.typeinfo.Types;

import org.apache.flink.api.connector.sink2.*;

import org.apache.flink.api.java.tuple.Tuple2;

import org.apache.flink.api.java.tuple.Tuple3;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import org.apache.flink.streaming.api.functions.source.legacy.SourceFunction;



import java.io.*;

import java.nio.file.*;

import java.util.*;

import java.util.concurrent.*;

import java.util.function.LongFunction;
import java.util.concurrent.atomic.LongAdder;



/** Local Flink replay. There is one authority and an independent Flink Agents branch. */

public final class NavigationPipelineJob {

    private static final Set<String> OPTIONS = Set.of("clip", "scenario-dir", "scenario", "run-id", "detect-url",

            "visual-url", "llm-url", "config", "faults", "out-dir", "enable-fa", "max-frames", "raw-jpeg", "pace-ms",
            "slow-paused", "strict-async-replay");

    private static final ConcurrentMap<String, Session> SESSIONS = new ConcurrentHashMap<>();

    private static final List<String> MAIN_FILES = List.of("fast", "risk", "tracks", "anomalies", "slow", "receipts");



    private NavigationPipelineJob() {}



    public static void main(String[] args) throws Exception {

        var options = parse(args);

        boolean enabled = flag(options, "enable-fa", true);

        boolean raw = flag(options, "raw-jpeg", false);

        int max = Integer.parseInt(options.getOrDefault("max-frames", "2147483647"));

        int paceMs = Integer.parseInt(options.getOrDefault("pace-ms", "8"));

        if (paceMs < 0) throw new IllegalArgumentException("--pace-ms must be nonnegative");

        if (max < 1) throw new IllegalArgumentException("--max-frames must be positive");

        if (options.containsKey("clip") == options.containsKey("scenario-dir")) {

            throw new IllegalArgumentException("Specify exactly one of --clip and --scenario-dir");

        }

        String scenario = required(options, "scenario"), run = required(options, "run-id");

        String output = Path.of(required(options, "out-dir")).toAbsolutePath().toString();

        var config = (options.containsKey("config") ? FusionConfig.fromJson(Files.readString(Path.of(options.get("config"))))

                : new FusionConfig()).validate();

        var clips = clips(options);

        String faults = options.containsKey("faults") ? Path.of(options.get("faults")).toAbsolutePath().toString() : null;

        String token = UUID.randomUUID().toString();

        var bridge = enabled ? new Bridge(token, flag(options, "strict-async-replay", true)) : null;

        if (enabled) SESSIONS.put(token, new Session(config, options.getOrDefault("visual-url", "http://127.0.0.1:18191"),

                options.get("llm-url"), flag(options, "slow-paused", false)));



        try {

            var env = StreamExecutionEnvironment.createLocalEnvironment(1);

            env.setRuntimeMode(RuntimeExecutionMode.STREAMING);

            env.setParallelism(1);

            env.setBufferTimeout(0);

            var source = env.addSource(new ReplaySource(clips, scenario, run, faults, max, config.pairingWindowUs, bridge, paceMs),

                    "Clip replay", Types.<Tuple3<String, String, String>>TUPLE(Types.STRING, Types.STRING, Types.STRING));

            var fast = source.keyBy(row -> Tuple2.of(row.f0, row.f1), Types.<Tuple2<String, String>>TUPLE(Types.STRING, Types.STRING))

                    .process(new FastLaneFusionFunction(config, options.getOrDefault("detect-url", "http://127.0.0.1:8088"), raw, bridge),

                            Types.<Tuple2<String, String>>TUPLE(Types.STRING, Types.STRING)).name("Authoritative fast lane");

            fast.sinkTo(new Journal(output, MAIN_FILES, null)).name("Fast lane JSONL");

            if (enabled) {

                var agents = AgentsExecutionEnvironment.getExecutionEnvironment(env);

                agents.getConfig().setStr(NavigationReviewAgent.SESSION, token);

                agents.getConfig().setBool(NavigationReviewAgent.DISTRIBUTED_LLM_CONFIGURED, llmConfigured(options));

                agents.fromDataStream(fast.getSideOutput(FastLaneFusionFunction.REVIEWS), new ReviewKey())

                        .apply(new NavigationReviewAgent(options.get("llm-url"))).toDataStream(Types.STRING)

                        .map(body -> Tuple2.of("fa_reviews", body), Types.<Tuple2<String, String>>TUPLE(Types.STRING, Types.STRING))

                        .returns(Types.TUPLE(Types.STRING, Types.STRING))

                        .sinkTo(new Journal(output, List.of("fa_reviews"), bridge)).name("FA review JSONL and revision feedback");

                agents.execute("NavigationPipelineJob " + scenario + "/" + run);

            } else {

                Files.writeString(Files.createDirectories(Path.of(output)).resolve("fa_reviews.jsonl"), "");

                env.execute("NavigationPipelineJob " + scenario + "/" + run);

            }

            System.out.printf("NavigationPipelineJob completed: clips=%d Flink=%s FA=%s%n", clips.size(),

                    org.apache.flink.runtime.util.EnvironmentInformation.getVersion(), enabled);

        } finally {

            var session = SESSIONS.remove(token);

            if (session != null) session.close();

        }

    }



    static Session session(String token) {

        var result = SESSIONS.get(token);

        if (result == null) throw new IllegalStateException("Navigation requires the JVM-local replay session");

        return result;

    }



    private static final class ReviewKey implements org.apache.flink.api.java.functions.KeySelector<

            Tuple3<String, String, String>, Tuple2<String, String>> {

        public Tuple2<String, String> getKey(Tuple3<String, String, String> row) {

            return Tuple2.of(row.f0, row.f1);

        }

    }



    private record Bridge(String token, boolean strictAsync) implements ReviewBridge {

        private Session local() { return session(token); }

        public boolean admit(String scenario, String run, String attempt) { return local().admit(attempt); }
        public boolean admit(ReviewInput input) { return local().admit(input); }
        public void complete(String scenario, String run, String attempt) { local().complete(scenario, run, attempt); }
        public boolean hasOutstanding(String scenario, String run) { return !local().outstanding.isEmpty(); }
        public String pollReviewResult(String scenario, String run) { return local().results.poll(); }
        public boolean offerRevision(Submission submission) { return local().offerRevision(submission) == null; }
        public Submission pollRevision(String scenario, String run) { return local().transport.pollRevision(scenario, run); }
        public void observeTime(String scenario, String run, long timeUs) { local().observeTime(scenario, run, timeUs); }
        public void replayEventProcessed() { local().replayWindow.release(); }
        public void clipFinished(String scenario, String run, String clip) { local().closedClips.add(clip); }
    }

    public static final class Session implements AutoCloseable {
        final FusionConfig config;
        final String visualUrl, llmUrl;
        final Phase2ReviewService phase2;
        final LocalRevisionTransport transport = new LocalRevisionTransport();
        final Set<String> outstanding = ConcurrentHashMap.newKeySet(), closedClips = ConcurrentHashMap.newKeySet();
        final Queue<String> results = new ConcurrentLinkedQueue<>();
        final Semaphore replayWindow = new Semaphore(4);
        private final ThreadPoolExecutor workers;
        private final ScheduledThreadPoolExecutor timer;
        private final Object state = new Object();
        private final Map<String, Attempt> attempts = new HashMap<>();
        private final Map<Subject, Integer> reserved = new HashMap<>();
        private final Map<Window, NavigationReviewAgent.Risk> windows = new HashMap<>();
        private final Map<Subject, NavigationReviewAgent.Risk> cooldowns = new HashMap<>();
        private final Map<List<String>, Retry> retries = new HashMap<>();
        private final Map<Run, Long> times = new HashMap<>();
        private final Map<String, NavigationReviewAgent.Timing> toolTimings = new ConcurrentHashMap<>();
        private final Map<String, LongAdder> commands = new ConcurrentHashMap<>(), receipts = new ConcurrentHashMap<>();
        private final LongAdder admitted = new LongAdder(), coalesced = new LongAdder(), bypassed = new LongAdder(),
                shed = new LongAdder(), timedOut = new LongAdder(), pending = new LongAdder(),
                expired = new LongAdder(), stale = new LongAdder();
        private volatile boolean paused;
        private long pauseGeneration;

        private record Run(String scenario, String run) {}
        private record Subject(Run run, String id) {}
        private record Window(Subject subject, AnomalyEvent.Type type, String id) {}
        private record Retry(long expiresAtUs, int attempts, Map<String, RevisionCommand> commands) {}

        private static final class Attempt {
            ReviewInput input;
            final Subject subject;
            final long deadline, pauseGeneration;
            final boolean bypass;
            boolean scheduled, running, finished, acknowledged;
            FutureTask<Void> task;
            ScheduledFuture<?> expiry;

            Attempt(ReviewInput input, Subject subject, long deadline, long pauseGeneration, boolean bypass) {
                this.input = input;
                this.subject = subject;
                this.deadline = deadline;
                this.pauseGeneration = pauseGeneration;
                this.bypass = bypass;
            }
        }

        Session(FusionConfig cfg, String visualUrl, String llmUrl) { this(cfg, visualUrl, llmUrl, false); }

        Session(FusionConfig cfg, String visualUrl, String llmUrl, boolean paused) {
            config = cfg;
            this.visualUrl = visualUrl;
            this.llmUrl = llmUrl;
            this.phase2 = new Phase2ReviewService(visualUrl, llmUrl, true, true);
            this.paused = paused;
            workers = new ThreadPoolExecutor(cfg.slowConcurrency, cfg.slowConcurrency, 0, TimeUnit.MILLISECONDS,
                    cfg.slowQueueCapacity == 0 ? new SynchronousQueue<>() : new ArrayBlockingQueue<>(cfg.slowQueueCapacity),
                    daemon("navigation-evidence"));
            timer = new ScheduledThreadPoolExecutor(1, daemon("navigation-review-deadline"));
            timer.setRemoveOnCancelPolicy(true);
        }

        public boolean paused() { return paused; }
        public void pause() {
            synchronized (state) {
                if (!paused) pauseGeneration++;
                paused = true;
            }
        }
        public void resume() { synchronized (state) { paused = false; } }

        boolean admit(String attempt) {
            synchronized (state) {
                return reserve(attempt, null, null, false) != null;
            }
        }

        boolean admit(ReviewInput input) {
            var anomaly = input.anomaly();
            var run = new Run(anomaly.scenarioId(), anomaly.runId());
            var subject = new Subject(run, NavigationReviewAgent.reviewSubject(input));
            var quadrant = NavigationReviewAgent.modalityWindow(anomaly.type());
            var risk = quadrant ? NavigationReviewAgent.admissionRisk(input, config) : null;
            var key = List.of(run.scenario(), run.run(), input.reviewId());
            synchronized (state) {
                if (paused) { shed.increment(); return false; }
                long now = times.getOrDefault(run, anomaly.eventTimeUs());
                var retry = retries.get(key);
                long expiresAtUs = retry == null ? input.expiresAtUs() : retry.expiresAtUs();
                if (now >= expiresAtUs) { expired.increment(); shed.increment(); return false; }
                if (retry != null && retry.attempts() > config.slowRetryBudget) {
                    shed.increment();
                    return false;
                }
                if (retry != null && retry.expiresAtUs() != input.expiresAtUs()) {
                    input = new ReviewInput(input.reviewId(), input.attemptId(), anomaly, retry.expiresAtUs(),
                            input.candidateVersions(), input.history(), input.rawRadar(), input.expectedEntityVersions());
                }
                var window = quadrant ? new Window(subject, anomaly.type(), NavigationReviewAgent.reviewWindow(input, config)) : null;
                var same = windows.get(window);
                var last = cooldowns.get(subject);
                long cooldownUs = config.anomalyWindowUs;
                boolean cooling = quadrant && last != null && risk.timeUs() - last.timeUs() < cooldownUs;
                boolean bypass = cooling && risk.escalates(last);
                if (quadrant && retry == null && ((same != null && !risk.escalates(same)) || cooling && !bypass)) {
                    coalesced.increment();
                    return false;
                }
                if (reserve(input.attemptId(), input, subject, bypass) == null) return false;
                if (quadrant) {
                    windows.put(window, risk);
                    cooldowns.put(subject, risk);
                    if (bypass) bypassed.increment();
                }
                retries.put(key, retry == null ? new Retry(input.expiresAtUs(), 1, new HashMap<>())
                        : new Retry(retry.expiresAtUs(), retry.attempts() + 1, retry.commands()));
                return true;
            }
        }

        // Called under state. Capacity includes work awaiting the agent action or journal acknowledgement.
        private Attempt reserve(String id, ReviewInput input, Subject subject, boolean bypass) {
            if (attempts.containsKey(id)) { coalesced.increment(); return null; }
            if (paused || attempts.size() >= config.slowConcurrency + config.slowQueueCapacity
                    || subject != null && reserved.getOrDefault(subject, 0) >= config.perEntityConcurrency) {
                shed.increment();
                return null;
            }
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(config.slowTimeoutMs);
            var attempt = new Attempt(input, subject, deadline, pauseGeneration, bypass);
            attempts.put(id, attempt);
            outstanding.add(id);
            if (subject != null) reserved.merge(subject, 1, Integer::sum);
            admitted.increment();
            if (input != null) arm(id, attempt, input);
            return attempt;
        }

        private void arm(String id, Attempt attempt, ReviewInput input) {
            attempt.expiry = timer.schedule(() -> {
                FutureTask<Void> task;
                synchronized (state) {
                    if (attempt.finished || attempt.acknowledged) return;
                    attempt.finished = true;
                    task = attempt.task;
                }
                if (task != null) {
                    task.cancel(true);
                    workers.remove(task);
                }
                timedOut.increment();
                publish(NavigationReviewAgent.fallback(input, "slow_timeout"));
            }, Math.max(0, attempt.deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
        }

        void complete(String scenario, String run, String id) {
            synchronized (state) {
                outstanding.remove(id);
                var attempt = attempts.get(id);
                if (attempt == null) return;
                attempt.acknowledged = true;
                if (attempt.expiry != null) attempt.expiry.cancel(false);
                release(id, attempt);
            }
        }

        private void release(String id, Attempt attempt) {
            if (!attempt.acknowledged || attempt.running) return;
            attempts.remove(id, attempt);
            if (attempt.subject != null) reserved.computeIfPresent(attempt.subject, (key, count) -> count == 1 ? null : count - 1);
        }

        ReviewInput admittedInput(ReviewInput input) {
            synchronized (state) {
                var attempt = attempts.get(input.attemptId());
                return attempt == null || attempt.finished ? null : attempt.input == null ? input : attempt.input;
            }
        }

        void scheduleShadow(ReviewInput input) {
            String id = input.attemptId();
            Attempt attempt;
            synchronized (state) {
                attempt = attempts.get(id);
                if (attempt == null || attempt.finished || attempt.scheduled) return;
                attempt.scheduled = true;
                if (attempt.expiry == null) arm(id, attempt, input);
            }
            phase2.submit(input).whenComplete((answer, error) -> finish(id, input, attempt, error == null ? answer
                    : NavigationReviewAgent.fallback(input, "review_unavailable")));
        }

        boolean schedule(ReviewInput input, LongFunction<NavigationReviewAgent.Answer> review) {
            String id = input.attemptId();
            Attempt attempt;
            FutureTask<Void> task;
            synchronized (state) {
                attempt = attempts.get(id);
                if (attempt == null || attempt.finished || attempt.scheduled) return false;
                attempt.scheduled = true;
                if (attempt.input == null) attempt.input = input;
                var admitted = attempt.input;
                if (attempt.expiry == null) arm(id, attempt, admitted);
                task = new FutureTask<>(() -> { runReview(id, admitted, attempt, review); return null; });
                attempt.task = task;
            }
            try {
                workers.execute(task);
            } catch (RejectedExecutionException ex) {
                var admitted = attempt.input == null ? input : attempt.input;
                finish(id, admitted, attempt, NavigationReviewAgent.fallback(admitted, "slow_lane_full"));
                shed.increment();
                return false;
            }
            return true;
        }

        private void runReview(String id, ReviewInput input, Attempt attempt, LongFunction<NavigationReviewAgent.Answer> review) {
            String invalid;
            synchronized (state) {
                if (attempt.finished || attempt.acknowledged) return;
                attempt.running = true;
                invalid = invalidReason(attempt, input, null);
            }
            try {
                var answer = invalid == null ? review.apply(attempt.deadline) : NavigationReviewAgent.fallback(input, invalid);
                finish(id, input, attempt, answer);
            } catch (RuntimeException ex) {
                finish(id, input, attempt, NavigationReviewAgent.fallback(input, "evidence_unavailable:" + ex.getClass().getSimpleName()));
            } finally {
                synchronized (state) {
                    attempt.running = false;
                    release(id, attempt);
                }
            }
        }

        private void finish(String id, ReviewInput input, Attempt attempt, NavigationReviewAgent.Answer answer) {
            synchronized (state) {
                if (attempt.finished || attempt.acknowledged) return;
                attempt.finished = true;
                attempt.expiry.cancel(false);
                if (System.nanoTime() >= attempt.deadline) {
                    answer = NavigationReviewAgent.fallback(input, "slow_timeout");
                } else if (answer.command() != null) {
                    var command = answer.command();
                    var retry = retries.get(List.of(answer.scenarioId(), answer.runId(), input.reviewId()));
                    var first = retry == null ? null : retry.commands().get(command.revisionId());
                    String invalid = invalidReason(attempt, input, first == null ? command : first);
                    if (invalid != null) {
                        answer = NavigationReviewAgent.blocked(answer, invalid);
                    } else if (first != null) {
                        answer = new NavigationReviewAgent.Answer(answer.attemptId(), answer.scenarioId(),
                                answer.runId(), first, answer.review());
                    } else if (retry != null) {
                        // Reuse the original command and its audit reference for the same revision on retry.
                        retry.commands().put(command.revisionId(), command);
                    }
                }
            }
            String reason = answer.review().path("reason").asText();
            if ("slow_timeout".equals(reason)) timedOut.increment();
            countBlock(reason);
            if (attempt.bypass) ((ObjectNode) answer.review()).put("cooldown_bypassed", true);
            publish(answer);
        }

        private void publish(NavigationReviewAgent.Answer answer) {
            if (answer.review().path("pending_fallback").asBoolean()) pending.increment();
            try {
                results.offer(NavigationReviewAgent.JSON.writeValueAsString(answer));
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        void observeTime(String scenario, String run, long timeUs) {
            var key = new Run(scenario, run);
            synchronized (state) { times.merge(key, timeUs, Math::max); }
        }

        private String invalidReason(Attempt attempt, ReviewInput input, RevisionCommand command) {
            var a = input.anomaly();
            var run = new Run(a.scenarioId(), a.runId());
            long expiresAtUs = input.expiresAtUs();
            if (command != null && command.expiresAtUs() != null) expiresAtUs = Math.min(expiresAtUs, command.expiresAtUs());
            if (times.getOrDefault(run, a.eventTimeUs()) >= expiresAtUs) return "review_expired";
            // Measurement versions advance on every frame. Structural validity is checked
            // transactionally by FusionEngine against the current hypothesis epoch and cannot-links.
            if (paused || attempt.pauseGeneration != pauseGeneration) return "slow_lane_paused";
            return null;
        }

        String offerRevision(RevisionTransport.Submission submission) {
            var command = submission.command();
            synchronized (state) {
                var attempt = attempts.get(submission.reviewId());
                String blocked = attempt == null || attempt.input == null ? "review_not_outstanding"
                        : invalidReason(attempt, attempt.input, command);
                if (blocked == null && transport.offerRevision(submission)) {
                    commands.computeIfAbsent(command.operation(), ignored -> new LongAdder()).increment();
                    return null;
                }
                if (blocked == null) blocked = "slow_revision_inbox_full";
                countBlock(blocked);
                pending.increment();
                return blocked;
            }
        }

        private void countBlock(String reason) {
            switch (reason) {
                case "review_expired" -> expired.increment();
                case "review_version_conflict" -> stale.increment();
                case "slow_lane_paused", "slow_revision_inbox_full" -> shed.increment();
                default -> { }
            }
        }

        void recordReceipt(RevisionReceipt receipt) {
            if (NavigationReviewAgent.terminal(receipt.status())) {
                receipts.computeIfAbsent(receipt.status(), ignored -> new LongAdder()).increment();
            }
        }

        public record MetricsSnapshot(int pendingQueueDepth, long admittedCount, long coalescedCount,
                                      long cooldownBypassCount, long shedCount, long timeoutCount,
                                      long pendingFallbackCount, long expiredCount, long versionBlockedCount,
                                      long toolInvocationCount, double toolAverageLatencyMs,
                                      Map<String, NavigationReviewAgent.ToolTiming> toolTimings,
                                      Map<String, Long> commandsIssuedByOp, Map<String, Long> terminalReceiptsByStatus) {}

        void recordToolTiming(String name, double latencyMs) {
            toolTimings.computeIfAbsent(name, ignored -> new NavigationReviewAgent.Timing()).record(latencyMs);
        }

        public MetricsSnapshot metricsSnapshot() {
            var tools = NavigationReviewAgent.toolTimingsSnapshot(toolTimings);
            long calls = tools.values().stream().mapToLong(NavigationReviewAgent.ToolTiming::callCount).sum();
            double total = tools.values().stream().mapToDouble(NavigationReviewAgent.ToolTiming::totalLatencyMs).sum();
            return new MetricsSnapshot(workers.getQueue().size(), admitted.sum(), coalesced.sum(), bypassed.sum(), shed.sum(),
                    timedOut.sum(), pending.sum(), expired.sum(), stale.sum(), calls, calls == 0 ? 0 : total / calls,
                    tools, NavigationReviewAgent.counts(commands), NavigationReviewAgent.counts(receipts));
        }

        @Override public void close() {
            phase2.close();
            timer.shutdownNow();
            workers.shutdownNow();
        }

        private static ThreadFactory daemon(String name) {
            return task -> {
                var thread = new Thread(task, name);
                thread.setDaemon(true);
                return thread;
            };
        }
    }


    private static final class ReplaySource implements SourceFunction<Tuple3<String, String, String>> {

        private final List<String> clips;

        private final String scenario, run, faults;

        private final int max;

        private final long windowUs;

        private final Bridge bridge;

        private final int paceMs;

        private volatile boolean running = true;



        ReplaySource(List<String> clips, String scenario, String run, String faults, int max, long windowUs, Bridge bridge, int paceMs) {

            this.clips = new ArrayList<>(clips);

            this.scenario = scenario;

            this.run = run;

            this.faults = faults;

            this.max = max;

            this.windowUs = windowUs;

            this.bridge = bridge;

            this.paceMs = paceMs;

        }



        public void run(SourceContext<Tuple3<String, String, String>> ctx) throws Exception {

            var injection = faults == null ? FaultInjectionConfig.none() : FaultInjectionConfig.fromJson(Path.of(faults));

            var reader = new UsvTrackClipReader();

            for (String clip : clips) {

                if (!running) break;

                var events = FastLaneJob.select(reader.read(Path.of(clip), null, scenario, run, injection), 1, max, windowUs);

                for (var event : events) {

                    // Offline replay preserves journal timestamps, not the recording's wall cadence.

                    if (bridge != null) {

                        while (running && !bridge.local().replayWindow.tryAcquire(20, TimeUnit.MILLISECONDS)) { }

                        if (running && !bridge.strictAsync() && paceMs > 0) Thread.sleep(paceMs);

                    }

                    if (!running) return;

                    emit(ctx, NavigationReviewAgent.JSON.writeValueAsString(event));

                }

                if (bridge != null) {

                    if (events.isEmpty()) continue;
                    String clipId = events.get(0).clipId();

                    long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(Math.max(30_000, bridge.local().config.slowTimeoutMs + 5_000));

                    while (running && !bridge.local().closedClips.remove(clipId)) {

                        if (System.nanoTime() >= deadline) throw new IllegalStateException("Review drain timed out: " + clipId
                                + " outstanding=" + bridge.local().outstanding.size()
                                + " metrics=" + bridge.local().metricsSnapshot());

                        emit(ctx, ReviewBridge.TICK);

                        Thread.sleep(10);

                    }

                }

            }

        }



        private void emit(SourceContext<Tuple3<String, String, String>> ctx, String json) {

            synchronized (ctx.getCheckpointLock()) { ctx.collect(Tuple3.of(scenario, run, json)); }

        }



        public void cancel() { running = false; }

    }



    private record Journal(String directory, List<String> streams, Bridge bridge) implements Sink<Tuple2<String, String>> {

        public SinkWriter<Tuple2<String, String>> createWriter(WriterInitContext ctx) throws IOException {

            var root = Files.createDirectories(Path.of(directory));

            var writers = new HashMap<String, BufferedWriter>();

            try {

                for (String stream : streams) writers.put(stream, Files.newBufferedWriter(root.resolve(stream + ".jsonl")));

            } catch (IOException e) {

                for (var writer : writers.values()) try { writer.close(); } catch (IOException ex) { e.addSuppressed(ex); }

                throw e;

            }

            return new SinkWriter<>() {

                public void write(Tuple2<String, String> row, Context ignored) throws IOException {

                    String stream = switch (row.f0) { case "updates" -> "slow"; default -> row.f0; };

                    if ("reviews".equals(stream)) {

                        // Admission refusals are also review observations, but have no FA OutputEvent.

                        return;

                    }

                    var json = NavigationReviewAgent.JSON;

                    String payload = row.f1;

                    NavigationReviewAgent.Answer answer = null;
                    boolean complete = false;
                    if (bridge != null) {
                        answer = json.readValue(payload, NavigationReviewAgent.Answer.class);
                        if (answer.command() != null) {
                            String blocked = bridge.local().offerRevision(new RevisionTransport.Submission(
                                    answer.attemptId(), answer.command(), answer.review().toString()));
                            if (blocked != null) answer = NavigationReviewAgent.blocked(answer, blocked);
                        }
                        complete = answer.command() == null;
                        payload = answer.review().toString();
                    }

                    var writer = writers.get(stream);
                    writer.write(microsecondFields(json.readTree(payload)).toString());
                    writer.newLine();
                    if (complete) bridge.complete(answer.scenarioId(), answer.runId(), answer.attemptId());
                }

                public void flush(boolean end) throws IOException {

                    for (var writer : writers.values()) writer.flush();

                }

                public void close() throws IOException {

                    IOException failure = null;

                    for (var writer : writers.values()) try { writer.close(); } catch (IOException e) {

                        if (failure == null) failure = e;

                        else failure.addSuppressed(e);

                    }

                    if (failure != null) throw failure;

                }

            };

        }

    }



    private static JsonNode microsecondFields(JsonNode node) {

        if (node.isArray()) node.forEach(NavigationPipelineJob::microsecondFields);

        if (node instanceof ObjectNode object) {

            var keys = new ArrayList<String>();

            object.fieldNames().forEachRemaining(keys::add);

            for (String key : keys) {

                var value = microsecondFields(object.get(key));

                if (key.endsWith("Us")) {

                    object.remove(key);

                    object.set(key.replaceAll("([a-z0-9])([A-Z])", "$1_$2").toLowerCase(Locale.ROOT), value);

                } else if (key.endsWith("Ms") && value.isNumber()) {

                    object.remove(key);

                    String name = key.substring(0, key.length() - 2).replaceAll("([a-z0-9])([A-Z])", "$1_$2");

                    object.put(name.toLowerCase(Locale.ROOT) + "_us", Math.round(value.asDouble() * 1000));

                }

            }

        }

        return node;

    }



    private static List<String> clips(Map<String, String> options) throws IOException {

        if (options.containsKey("clip")) return List.of(Path.of(options.get("clip")).toAbsolutePath().toString());

        try (var paths = Files.list(Path.of(options.get("scenario-dir")))) {

            var result = paths.filter(p -> Files.isDirectory(p.resolve("img1")))

                    .sorted(Comparator.comparing(p -> p.getFileName().toString())).map(p -> p.toAbsolutePath().toString()).toList();

            if (result.isEmpty()) throw new IllegalArgumentException("--scenario-dir contains no clips");

            return result;

        }

    }

    static boolean llmConfigured(Map<String, String> options) {
        return options.containsKey("llm-url") && !options.get("llm-url").isBlank();
    }



    private static Map<String, String> parse(String[] args) {

        var options = new HashMap<String, String>();

        for (int i = 0; i < args.length; i++) {

            String option = args[i];

            if (!option.startsWith("--") || !OPTIONS.contains(option.substring(2))) {

                throw new IllegalArgumentException("Unknown option " + option);

            }

            String name = option.substring(2);

            String value;

            if (i + 1 < args.length && !args[i + 1].startsWith("--")) value = args[++i];

            else if (name.equals("raw-jpeg")) value = "true";

            else throw new IllegalArgumentException("Missing value for " + option);

            if (options.putIfAbsent(name, value) != null) throw new IllegalArgumentException("Duplicate option " + option);

        }

        return options;

    }



    private static String required(Map<String, String> options, String key) {

        String value = options.get(key);

        if (value == null || value.isBlank()) throw new IllegalArgumentException("Required option --" + key);

        return value;

    }



    private static boolean flag(Map<String, String> options, String key, boolean fallback) {

        String value = options.getOrDefault(key, Boolean.toString(fallback));

        if (!value.equals("true") && !value.equals("false")) throw new IllegalArgumentException("Expected true or false for --" + key);

        return Boolean.parseBoolean(value);

    }

}

