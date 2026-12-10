package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.*;
import cn.ship716.nav.replay.ClipBoundaryEvent;
import cn.ship716.nav.replay.NavInputEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.*;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.net.URI;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
/** Keyed runtime for bounded replay. Restores the active clip and applied command history. */
public final class FastLaneFusionFunction extends KeyedProcessFunction<Tuple2<String, String>,
        Tuple3<String, String, String>, Tuple2<String, String>> implements CheckpointedFunction {
    public static final OutputTag<Tuple3<String, String, String>> REVIEWS = new OutputTag<>("navigation-reviews") {};
    public static final String RADAR_ARRIVAL_PREFIX = "__INDEPENDENT_RADAR_ARRIVAL__:";
    public static final String RADAR_ORDERED_ARRIVAL_PREFIX = "__ORDERED_RADAR_ARRIVAL__:";
    public static final String RADAR_END_PREFIX = "__INDEPENDENT_RADAR_END__:";
    private static final FusionEngine.Outputs NOOP_OUTPUTS = new FusionEngine.Outputs() {
        public void urgent(FastSinkEvent alert) {}
        public void tracks(FrameTracks frame) {}
        public void anomaly(AnomalyEvent anomaly) {}
        public void update(SlowSinkEvent update) {}
    };
    private record Pending(AnomalyEvent anomaly, String id, long expiresAtUs, long lastDispatchUs, ReviewInput frozen,
                           long evidenceGeneration) implements Serializable {}
    private record ActiveClip(Tuple2<String, String> key, FusionEngine engine,
                              Map<String, Pending> pending, NavInputEvent ending,
                              List<EvidenceRingBuffer.Evidence> evidence) implements Serializable {}
    private record ActiveState(List<ActiveClip> clips, Set<String> outstanding,
                               Map<Tuple2<String, String>, Long> reorderNext,
                               Map<Tuple2<String, String>, TreeMap<Long, FastLaneEnvelope>> reorderBuffer,
                               Map<Tuple2<String, String>, RunState> runs,
                               Map<EvidenceRingBuffer.ClipKey, List<EvidenceRingBuffer.Evidence>> historicalEvidence) implements Serializable {}

    private static final class RunState implements Serializable {
        private static final long serialVersionUID = 1L;
        long latestEvent = Long.MIN_VALUE;
        long latestAnomaly = Long.MIN_VALUE;
        Map<String, List<NavInputEvent>> queuedRadar = new LinkedHashMap<>();
        Set<String> radarCompleteClips = new HashSet<>();
        Map<String, NavInputEvent> deferredEnd = new LinkedHashMap<>();
        Map<String, Long> routineAdmission = new HashMap<>();
        FusionEngine closed;
        final TreeMap<Long, List<RevisionTransport.Submission>> future = new TreeMap<>();
        final Map<String, Set<String>> waitingAttempts = new LinkedHashMap<>();
        Map<String, Long> shadowObserved = new LinkedHashMap<>();
        final Map<String, RevisionReceipt> external = new LinkedHashMap<>();
        final Map<EvidenceRingBuffer.ClipKey, Long> historicalEvidence = new LinkedHashMap<>();
    }

    private transient ListState<String> receiptCheckpoint;
    private transient ListState<byte[]> activeCheckpoint;
    private transient Map<String, RevisionReceipt> settledByCommandTime;
    private transient Set<String> legacyAppliedKeys;
    private transient long legacyReplayTime;
    private transient Map<Tuple2<String, String>, RunState> runs;
    private final FusionConfig config;
    private final ReviewBridge bridge;
    private transient Map<Tuple2<String, String>, Map<String, Pending>> pending;
    private transient Map<Tuple2<String, String>, NavInputEvent> ending;
    private final String detectUrl;
    private final boolean rawJpeg;
    private transient Map<Tuple2<String, String>, FusionEngine> engines;
    private transient Map<Tuple2<String, String>, Long> reorderNext;
    private transient Map<Tuple2<String, String>, TreeMap<Long, FastLaneEnvelope>> reorderBuffer;
    private transient HttpDetectionClient detector;
    private transient ObjectMapper json;
    private transient FrameJournalCodec frameJournal;
    private final boolean captureOperationalTiming;
    private final boolean radarRiskPreview;
    private final boolean explicitInputEnd;

    public FastLaneFusionFunction(FusionConfig config, String detectUrl, boolean rawJpeg) {
        this(config, detectUrl, rawJpeg, null);
    }

    public FastLaneFusionFunction(FusionConfig config, String detectUrl, boolean rawJpeg, ReviewBridge bridge) {
        this(config, detectUrl, rawJpeg, bridge, false);
    }

    public FastLaneFusionFunction(FusionConfig config, String detectUrl, boolean rawJpeg, ReviewBridge bridge,
                                  boolean captureOperationalTiming) {
        this(config, detectUrl, rawJpeg, bridge, captureOperationalTiming, false);
    }

    public FastLaneFusionFunction(FusionConfig config, String detectUrl, boolean rawJpeg, ReviewBridge bridge,
                                  boolean captureOperationalTiming, boolean radarRiskPreview) {
        this(config, detectUrl, rawJpeg, bridge, captureOperationalTiming, radarRiskPreview, false);
    }

    public FastLaneFusionFunction(FusionConfig config, String detectUrl, boolean rawJpeg, ReviewBridge bridge,
                                  boolean captureOperationalTiming, boolean radarRiskPreview, boolean explicitInputEnd) {
        this.explicitInputEnd = explicitInputEnd;
        this.radarRiskPreview = radarRiskPreview;
        this.captureOperationalTiming = captureOperationalTiming;
        this.config = config;
        this.bridge = bridge;
        this.detectUrl = detectUrl;
        this.rawJpeg = rawJpeg;
    }

    @Override
    public void initializeState(FunctionInitializationContext context) throws Exception {
        engines = new HashMap<>();
        reorderNext = new HashMap<>();
        reorderBuffer = new HashMap<>();
        pending = new HashMap<>();
        ending = new HashMap<>();
        settledByCommandTime = new LinkedHashMap<>();
        legacyAppliedKeys = new LinkedHashSet<>();
        runs = new HashMap<>();
        legacyReplayTime = Long.MIN_VALUE;
        receiptCheckpoint = context.getOperatorStateStore().getListState(new ListStateDescriptor<>("applied-receipts-v1", String.class));
        activeCheckpoint = context.getOperatorStateStore().getListState(new ListStateDescriptor<>("active-clips-v1", byte[].class));
        var receiptJson = new ObjectMapper();
        for (String entry : receiptCheckpoint.get()) {
            if (entry.startsWith("time:")) {
                legacyReplayTime = Math.max(legacyReplayTime, Long.parseLong(entry.substring(5)));
            } else if (entry.startsWith("[")) {
                var legacy = receiptJson.readTree(entry);
                legacyAppliedKeys.add(receiptKey(legacy.get(0).asText(), legacy.get(1).asText(), legacy.get(2).asText()));
            } else if (entry.startsWith("{")) {
                var receipt = receiptJson.readValue(entry, RevisionReceipt.class);
                if (!explicit(receipt)) rememberLegacyReceipt(receipt);
            } else {
                legacyAppliedKeys.add(entry);
            }
        }
        var outstanding = new LinkedHashSet<String>();
        var restoredEvidence = new LinkedHashMap<EvidenceRingBuffer.ClipKey, Set<EvidenceRingBuffer.Evidence>>();
        for (byte[] bytes : activeCheckpoint.get()) {
            try (var input = new ObjectInputStream(new ByteArrayInputStream(bytes)) {
                @Override protected Class<?> resolveClass(ObjectStreamClass descriptor) throws IOException, ClassNotFoundException {
                    return Class.forName(descriptor.getName(), false, FastLaneFusionFunction.class.getClassLoader());
                }
            }) {
                var state = (ActiveState) input.readObject();
                if (state.runs() != null) state.runs().forEach(this::mergeRun);
                if (state.reorderNext() != null) state.reorderNext().forEach((key, value) -> reorderNext.merge(key, value, Math::max));
                if (state.reorderBuffer() != null) state.reorderBuffer().forEach((key, value) -> {
                    var buffer = reorderBuffer.computeIfAbsent(key, ignored -> new TreeMap<>());
                    value.forEach(buffer::putIfAbsent);
                });
                for (var clip : state.clips()) {
                    engines.merge(clip.key(), clip.engine(), FusionEngine::mergeCheckpoint);
                    var run = run(clip.key());
                    run.latestEvent = Math.max(run.latestEvent, clip.engine().latestFrameTimeUs());
                    if (run.routineAdmission == null) run.routineAdmission = new HashMap<>();
                    if (clip.pending() != null) clip.pending().forEach((id, review) ->
                            pending.computeIfAbsent(clip.key(), ignored -> new LinkedHashMap<>()).merge(id, review,
                                    (a, b) -> a.lastDispatchUs() >= b.lastDispatchUs() ? a : b));
                    if (clip.ending() != null) ending.merge(clip.key(), clip.ending(),
                            (a, b) -> a.eventTimeUs() >= b.eventTimeUs() ? a : b);
                    restoredEvidence.computeIfAbsent(clip.engine().evidenceKey(), ignored -> new LinkedHashSet<>())
                            .addAll(clip.evidence());
                }
                if (state.historicalEvidence() != null) state.historicalEvidence().forEach((clip, evidence) ->
                        restoredEvidence.computeIfAbsent(clip, ignored -> new LinkedHashSet<>()).addAll(evidence));
                if (state.outstanding() != null) outstanding.addAll(state.outstanding());
            }
        }
        var cache = EvidenceRingBuffer.nodeCache();
        restoredEvidence.forEach((clip, evidence) -> {
            cache.clear(clip);
            evidence.stream().sorted(java.util.Comparator.comparingLong(e -> e.track().eventTimeUs()))
                    .forEach(e -> cache.append(clip, e, config));
        });
        reorderBuffer.forEach((key, buffer) -> buffer.headMap(reorderNext.getOrDefault(key, 0L)).clear());
        runs.forEach((key, run) -> {
            var active = engines.get(key);
            if (active != null && run.closed != null) {
                active.mergeRunHistory(run.closed);
                run.closed = null;
            }
        });
        if (bridge != null) {
            bridge.restoreOutstanding(outstanding);
            for (var receipt : bridge.loadCommittedReceipts()) {
                if (receipt != null && receipt.commandId() != null && !receipt.commandId().isBlank()
                        && switch (receipt.status()) {
                            case RevisionReceipt.WAITING, RevisionReceipt.APPLIED, RevisionReceipt.REJECTED,
                                 RevisionReceipt.EXPIRED, RevisionReceipt.ROLLED_BACK -> true;
                            default -> false;
                        }) {
                    run(Tuple2.of(receipt.scenarioId(), receipt.runId())).external.merge(
                            externalKey(receipt), receipt, FastLaneFusionFunction::newerReceipt);
                }
            }
        }
    }

    private RunState run(Tuple2<String, String> key) {
        var state = runs.computeIfAbsent(Tuple2.of(key.f0, key.f1), ignored -> new RunState());
        // Checkpoints written before independent radar lanes were introduced deserialize the
        // added collections as null; initialize lazily so upgrades remain restart-safe.
        if (state.queuedRadar == null) state.queuedRadar = new LinkedHashMap<>();
        if (state.radarCompleteClips == null) state.radarCompleteClips = new HashSet<>();
        if (state.deferredEnd == null) state.deferredEnd = new LinkedHashMap<>();
        return state;
    }

    private void mergeRun(Tuple2<String, String> key, RunState incoming) {
        var current = run(key);
        current.latestEvent = Math.max(current.latestEvent, incoming.latestEvent);
        current.latestAnomaly = Math.max(current.latestAnomaly, incoming.latestAnomaly);
        if (incoming.closed != null) current.closed = current.closed == null ? incoming.closed
                : current.closed.mergeCheckpoint(incoming.closed);
        incoming.future.forEach((time, batch) -> {
            var merged = current.future.computeIfAbsent(time, ignored -> new ArrayList<>());
            for (var submission : batch) if (!merged.contains(submission)) merged.add(submission);
        });
        incoming.waitingAttempts.forEach((id, attempts) ->
                current.waitingAttempts.computeIfAbsent(id, ignored -> new LinkedHashSet<>()).addAll(attempts));
        incoming.historicalEvidence.forEach((clip, time) -> current.historicalEvidence.merge(clip, time, Math::max));
        incoming.external.forEach((id, receipt) -> current.external.merge(id, receipt, FastLaneFusionFunction::newerReceipt));
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) throws Exception {
        var receipts = new ArrayList<String>(legacyAppliedKeys);
        for (var receipt : settledByCommandTime.values()) receipts.add(json.writeValueAsString(receipt));
        if (legacyReplayTime != Long.MIN_VALUE) receipts.add("time:" + legacyReplayTime);
        receiptCheckpoint.update(receipts);
        var clips = new ArrayList<ActiveClip>();
        engines.forEach((key, engine) -> clips.add(new ActiveClip(key, engine, pending.get(key), ending.get(key),
                EvidenceRingBuffer.nodeCache().snapshot(engine.evidenceKey()))));
        var historicalEvidence = new LinkedHashMap<EvidenceRingBuffer.ClipKey, List<EvidenceRingBuffer.Evidence>>();
        runs.values().forEach(run -> run.historicalEvidence.keySet().forEach(clip ->
                historicalEvidence.put(clip, EvidenceRingBuffer.nodeCache().snapshot(clip))));
        var bytes = new ByteArrayOutputStream();
        try (var output = new ObjectOutputStream(bytes)) {
            output.writeObject(new ActiveState(clips, bridge == null ? Set.of() : bridge.outstandingSnapshot(),
                    reorderNext, reorderBuffer, runs, historicalEvidence));
        }
        activeCheckpoint.update(List.of(bytes.toByteArray()));
    }

    private static String receiptKey(String scenario, String run, String commandId) {
        return scenario + "|" + run + "|" + commandId;
    }

    private static String receiptTimeKey(String scenario, String run, String commandId, long eventTimeUs) {
        return receiptKey(scenario, run, commandId) + "|" + eventTimeUs;
    }

    private static boolean explicit(RevisionReceipt receipt) {
        return receipt.revisionId() != null && !receipt.revisionId().isBlank();
    }

    private static String externalKey(RevisionReceipt receipt) {
        return explicit(receipt) ? "revision:" + receipt.revisionId()
                : legacyExternalKey(receipt.commandId(), receipt.eventTimeUs());
    }

    private static String legacyExternalKey(String commandId, long timeUs) {
        return "command:" + commandId + "|" + timeUs;
    }

    private static RevisionReceipt newerReceipt(RevisionReceipt a, RevisionReceipt b) {
        boolean waitingA = RevisionReceipt.WAITING.equals(a.status());
        boolean waitingB = RevisionReceipt.WAITING.equals(b.status());
        if (waitingA != waitingB) return waitingA ? b : a;
        if (RevisionReceipt.APPLIED.equals(a.status()) && RevisionReceipt.REJECTED.equals(b.status())) return a;
        if (RevisionReceipt.APPLIED.equals(b.status()) && RevisionReceipt.REJECTED.equals(a.status())) return b;
        return a.emittedAtUs() >= b.emittedAtUs() ? a : b;
    }

    private void rememberLegacyReceipt(RevisionReceipt receipt) {
        if (receipt.commandId() != null && !receipt.commandId().isBlank()) {
            settledByCommandTime.merge(receiptTimeKey(receipt.scenarioId(), receipt.runId(), receipt.commandId(),
                    receipt.eventTimeUs()), receipt, FastLaneFusionFunction::newerReceipt);
        }
    }

    private long effectiveEventTimeUs(Tuple2<String, String> key, FusionEngine engine) {
        var run = run(key);
        return engine == null ? run.latestEvent : Math.max(engine.latestFrameTimeUs(), run.latestAnomaly);
    }

    private RevisionReceipt checkpointDuplicate(RevisionCommand command, RevisionReceipt original, long time) {
        if (original != null && !RevisionReceipt.APPLIED.equals(original.status())) return original;
        return new RevisionReceipt(command.scenarioId(), command.runId(), command.clipId(), command.commandId(),
                command.targetId(), command.eventTimeUs(), Math.max(time, command.eventTimeUs()),
                "duplicate", "checkpoint_replay", original == null ? null : original.version(), command.revisionId(),
                command.scope(), original == null ? List.of() : original.canonicalEntityIds(),
                original == null ? Map.of() : original.beforeVersions(), original == null ? Map.of() : original.afterVersions(),
                original == null ? null : original.decisionRef(), command.rollbackOf(), original != null && original.finalized());
    }

    @Override
    public void open(OpenContext context) {
        if (detectUrl != null) detector = new HttpDetectionClient(detectUrl, config, rawJpeg);
        json = new ObjectMapper(com.fasterxml.jackson.core.JsonFactory.builder()
                .enable(com.fasterxml.jackson.core.StreamReadFeature.USE_FAST_DOUBLE_PARSER)
                .enable(com.fasterxml.jackson.core.StreamWriteFeature.USE_FAST_DOUBLE_WRITER).build());
        if (captureOperationalTiming && explicitInputEnd) frameJournal = new FrameJournalCodec(json);
    }

    @Override
    public void processElement(Tuple3<String, String, String> row, Context ctx,
                               Collector<Tuple2<String, String>> out) throws Exception {
        try {
            processReplayRow(row, ctx, out);
        } finally {
            if (bridge != null && !ReviewBridge.TICK.equals(row.f2)) bridge.replayEventProcessed();
        }
    }

    private void processReplayRow(Tuple3<String, String, String> row, Context ctx,
                                  Collector<Tuple2<String, String>> out) throws Exception {
        var key = ctx.getCurrentKey();
        var engine = engines.get(key);
        if (bridge != null) drain(key, engine, ctx, out);
        if (ReviewBridge.TICK.equals(row.f2)) {
            engine = engines.get(key);
            if (engine != null && !ending.containsKey(key))
                engine.onIdle(System.nanoTime() / 1_000L, outputs(out, null, ctx));
            return;
        }
        boolean localRadar = row.f2.startsWith(RadarArrivalCodec.LOCAL_PREFIX);
        boolean binaryRadar = row.f2.startsWith(RadarArrivalCodec.PREFIX);
        boolean orderedRadar = row.f2.startsWith(RADAR_ORDERED_ARRIVAL_PREFIX);
        if (localRadar || binaryRadar || orderedRadar || row.f2.startsWith(RADAR_ARRIVAL_PREFIX)) {
            RadarArrivalCodec.Arrival arrival = localRadar ? RadarArrivalCodec.decodeLocal(row.f2)
                    : binaryRadar ? RadarArrivalCodec.decode(row.f2) : null;
            int prefixLength = orderedRadar ? RADAR_ORDERED_ARRIVAL_PREFIX.length() : RADAR_ARRIVAL_PREFIX.length();
            var event = arrival == null ? json.readValue(row.f2.substring(prefixLength), NavInputEvent.class)
                    : NavInputEvent.radar(arrival.sweep());
            if (arrival != null) orderedRadar = arrival.ordered();
            if (event.sweep() == null || !Objects.equals(event.scenarioId(), key.f0)
                    || !Objects.equals(event.runId(), key.f1))
                throw new IOException("Independent radar lane carried an invalid sweep or run identity");
            var run = run(key);
            engine = engines.get(key);
            if (engine == null || !engine.acceptsClip(event.clipId())) {
                if (run.radarCompleteClips.contains(event.clipId())) return;
                var queued = run.queuedRadar.computeIfAbsent(event.clipId(), ignored -> new ArrayList<>());
                if (queued.size() >= 1024) throw new IOException("Independent radar pre-start buffer exhausted");
                queued.add(event);
            } else {
                if (ending.containsKey(key)) throw new IOException("Radar event arrived after completed radar lane marker");
                long arrivalUs = System.currentTimeMillis() * 1_000L;
                PipelineTiming.radar("fusion_radar_input", event.sweep(), arrivalUs);
                if (arrival != null) engine.stagePreparedRadar(event.sweep(), arrival.prepared());
                engine.previewRadarRisk(event, outputs(out, null, ctx, arrivalUs, event.eventTimeUs()));
                processNavEvent(key, event, null, ctx, out, orderedRadar);
            }
            return;
        }
        if (row.f2.startsWith(RADAR_END_PREFIX)) {
            var event = json.readValue(row.f2.substring(RADAR_END_PREFIX.length()), NavInputEvent.class);
            if (event.boundary() == null || event.boundary().phase() != ClipBoundaryEvent.Phase.END
                    || !Objects.equals(event.scenarioId(), key.f0) || !Objects.equals(event.runId(), key.f1))
                throw new IOException("Independent radar lane carried an invalid completion marker");
            var run = run(key);
            if (!run.radarCompleteClips.add(event.clipId())) return;
            var deferred = run.deferredEnd.remove(event.clipId());
            engine = engines.get(key);
            if (deferred != null && engine != null && engine.acceptsClip(event.clipId()))
                processNavEvent(key, deferred, null, ctx, out);
            return;
        }
        if (row.f2.startsWith(ReviewBridge.ACK_PROBE)) {
            var probe = json.readTree(row.f2.substring(ReviewBridge.ACK_PROBE.length()));
            if (!engines.containsKey(key) && isReorderEmpty(key)) bridge.confirmFinished(key.f0, key.f1,
                    probe.path("clip").asText(), probe.path("probe").asText());
            return;
        }
        if (FastLaneEnvelope.isEnvelope(row.f2)) {
            FastLaneEnvelope incoming = FastLaneEnvelope.decode(json, row.f2);
            PipelineTiming.image("fusion_image_input", incoming.event());
            long expected = reorderNext.getOrDefault(key, 0L);
            if (incoming.seq() < expected) return;
            var stableKey = Tuple2.of(key.f0, key.f1);
            var buffer = reorderBuffer.computeIfAbsent(stableKey, ignored -> new TreeMap<>());
            boolean fresh = buffer.putIfAbsent(incoming.seq(), incoming) == null;
            if (radarRiskPreview && fresh && incoming.seq() != expected && incoming.event().sweep() != null) {
                if (engine != null && !ending.containsKey(key)) {
                    var event = incoming.event();
                    engine.previewRadarRisk(event, outputs(out, null, ctx,
                            System.currentTimeMillis() * 1_000L, event.eventTimeUs()));
                }
            }
            FastLaneEnvelope ready;
            while ((ready = buffer.remove(expected)) != null) {
                expected++;
                reorderNext.put(Tuple2.of(key.f0, key.f1), expected);
                // Admission markers fill gaps in camera sequence order. They contain no observation.
                if (ready.event().frame()!=null && ready.detection()!=null
                        && "live_frame_skipped".equals(ready.detection().status())
                        && "live-admission".equals(ready.detection().backend())) continue;
                PipelineTiming.image("fusion_image_ordered", ready.event());
                processNavEvent(key, ready.event(), ready.detection(), ctx, out, ready.orderedLane(), ready.uniqueImageTimes());
            }
            if (buffer.isEmpty()) reorderBuffer.remove(Tuple2.of(key.f0, key.f1));
        } else {
            NavInputEvent event = json.readValue(row.f2, NavInputEvent.class);
            processNavEvent(key, event, null, ctx, out);
        }
    }

    private boolean isReorderEmpty(Tuple2<String, String> key) {
        var buffer = reorderBuffer.get(key);
        return buffer == null || buffer.isEmpty();
    }

    private void processNavEvent(Tuple2<String, String> key, NavInputEvent event, DetectionResult preDetected,
                                 Context ctx, Collector<Tuple2<String, String>> out) throws Exception {
        processNavEvent(key, event, preDetected, ctx, out, false);
    }

    private void processNavEvent(Tuple2<String, String> key, NavInputEvent event, DetectionResult preDetected,
                                 Context ctx, Collector<Tuple2<String, String>> out, boolean orderedLane) throws Exception {
        processNavEvent(key, event, preDetected, ctx, out, orderedLane, false);
    }

    private void processNavEvent(Tuple2<String, String> key, NavInputEvent event, DetectionResult preDetected,
                                 Context ctx, Collector<Tuple2<String, String>> out, boolean orderedLane,
                                 boolean uniqueImageTimes) throws Exception {
        var engine = engines.get(key);
        var run = run(key);
        var anomalies = new ArrayList<AnomalyEvent>();
        var outputs = outputs(out, anomalies, ctx, System.currentTimeMillis() * 1_000L, event.eventTimeUs());
        if (event.boundary() != null && event.boundary().phase() == ClipBoundaryEvent.Phase.START) {
            if (engine != null) throw new IllegalStateException("Previous clip has no END: " + key);
            var stableKey = Tuple2.of(key.f0, key.f1);
            engine = run.closed == null
                    ? new FusionEngine(config, key.f0, key.f1, event.clipId(), event.eventTimeUs(), explicitInputEnd)
                    : run.closed.nextClip(event.clipId(), event.eventTimeUs());
            run.closed = null;
            run.latestEvent = Math.max(run.latestEvent, event.eventTimeUs());
            engines.put(stableKey, engine);
            if (bridge != null) pending.put(stableKey, new LinkedHashMap<>());
            engine.retryPending(outputs);
            var queuedRadar = run.queuedRadar.remove(event.clipId());
            if (queuedRadar != null) for (var radarEvent : queuedRadar)
                processNavEvent(key, radarEvent, null, ctx, out);
            if (bridge != null) {
                bridge.observeTime(key.f0, key.f1, event.eventTimeUs());
                drain(key, engine, ctx, out);
            }
            return;
        }
        if (engine == null || !engine.acceptsClip(event.clipId())) throw new IllegalStateException("Event outside active clip: " + event.clipId());
        if (ending.containsKey(key)) throw new IllegalStateException("Event after END: " + event.clipId());
        if (radarRiskPreview && event.boundary() != null
                && event.boundary().phase() == ClipBoundaryEvent.Phase.END
                && !run.radarCompleteClips.contains(event.clipId())) {
            var prior = run.deferredEnd.putIfAbsent(event.clipId(), event);
            if (prior != null && !prior.equals(event)) throw new IOException("Conflicting deferred clip END");
            return;
        }
        run.latestEvent = Math.max(run.latestEvent, event.eventTimeUs());
        run.historicalEvidence.entrySet().removeIf(entry -> {
            if (run.latestEvent - entry.getValue() <= config.historyHorizonUs) return false;
            EvidenceRingBuffer.nodeCache().clear(entry.getKey());
            return true;
        });
        long processingArrivalClockUs = System.nanoTime() / 1_000L;
        if (event.boundary() != null) engine.finish(event.emittedAtUs(), processingArrivalClockUs, outputs);
        else {
            DetectionResult detection = null;
            if (event.frame() != null && preDetected == null && detector == null) throw new IOException("Missing in-process frame detection");
            if (event.frame() != null) detection = preDetected != null ? preDetected
                    : detector.detect(event.frame(), event.simulateDetectionTimeout()).get();
            engine.accept(event, detection, processingArrivalClockUs, outputs, orderedLane, uniqueImageTimes);
        }
        if (bridge == null) {
            if (event.boundary() != null) release(key, engine);
            return;
        }
        bridge.observeTime(key.f0, key.f1, effectiveEventTimeUs(key, engine));
        dispatchAnomalies(key, engine, ctx, out, anomalies);
        if (event.boundary() != null) ending.put(Tuple2.of(key.f0, key.f1), event);
        drain(key, engine, ctx, out);
    }

    private void dispatchAnomalies(Tuple2<String, String> key, FusionEngine engine, Context ctx,
                                   Collector<Tuple2<String, String>> out, List<AnomalyEvent> anomalies) throws Exception {
        var reviews = pending.computeIfAbsent(Tuple2.of(key.f0, key.f1), ignored -> new LinkedHashMap<>());
        var run = run(key);
        // Reserve the subject for an identity review before same-frame modality events compete for it.
        var ordered = anomalies.stream().sorted(java.util.Comparator.comparing(
                anomaly -> anomaly.type() != AnomalyEvent.Type.OCCLUSION_RELINK)).toList();
        for (var anomaly : ordered) {
            run.latestAnomaly = Math.max(run.latestAnomaly, anomaly.eventTimeUs());
            long expires = anomaly.eventTimeUs() + config.reviewWaitUs;
            String id = UUID.nameUUIDFromBytes(json.writeValueAsBytes(java.util.Arrays.asList(
                    anomaly.scenarioId(), anomaly.runId(), anomaly.clipId(), anomaly.targetId(), anomaly.type(),
                    anomaly.eventTimeUs(), anomaly.radarSweepTimeUs(), anomaly.candidateTrackId(), anomaly.detail()))).toString();
            // Watermark-late sweeps without a bound target are already preserved on the anomaly
            // journal. They cannot form an identity-review case and must not saturate FA admission.
            if (anomaly.type() == AnomalyEvent.Type.LATE_RADAR && anomaly.targetId() == null
                    && anomaly.detail() != null && anomaly.detail().contains("late_reason=event_time_watermark")) continue;
            if (anomaly.type() == AnomalyEvent.Type.OCCLUSION_RELINK) {
                long generation = engine.relinkEvidenceGeneration(anomaly.targetId());
                // Each sample in the same generation may contain different useful views.
                reviews.values().removeIf(review -> review.lastDispatchUs() == 0
                        && Objects.equals(review.anomaly().targetId(), anomaly.targetId())
                        && review.evidenceGeneration() != generation);
                if (reviews.size() >= config.slowQueueCapacity + config.slowConcurrency) {
                    out.collect(localAdmissionRefusal(json, id, id + "-" + anomaly.eventTimeUs(), anomaly.eventTimeUs()));
                    continue;
                }
                reviews.putIfAbsent(id, new Pending(anomaly, id, expires, 0, null, generation));
            } else {
                if (anomaly.targetId() != null && reviews.values().stream().anyMatch(review ->
                        anomaly.targetId().equals(review.anomaly().targetId()))) continue;
                if (anomaly.type() == AnomalyEvent.Type.MISSING_EVIDENCE) {
                    long clock = anomaly.eventTimeUs();
                    String subject = Objects.toString(anomaly.targetId(), "clip:" + anomaly.clipId());
                    run.routineAdmission.values().removeIf(stamp -> clock - stamp >= config.anomalyWindowUs);
                    if (!reviews.isEmpty() || run.routineAdmission.putIfAbsent(subject, clock) != null) {
                        out.collect(Tuple2.of("reviews", json.writeValueAsString(Map.of("reviewId", id,
                                "status", "conservative", "reason", "routine_review_throttled", "eventTimeUs", clock))));
                        continue;
                    }
                }
                var request = request(new Pending(anomaly, id, expires, 0, null, 0), engine, true);
                if (bridge.admit(request)) send(ctx, anomaly.type().name(), json.writeValueAsString(request));
                else out.collect(localAdmissionRefusal(json, id, request.attemptId(), anomaly.eventTimeUs()));
            }
        }
    }

    private static final long RELINK_EVIDENCE_LOOKAHEAD_US = 500_000;

    private void dispatchRelinks(Tuple2<String,String> key, FusionEngine engine, Context ctx) throws Exception {
        var reviews = pending.get(key);
        if (reviews == null) return;
        for (var iterator = reviews.entrySet().iterator(); iterator.hasNext();) {
            var entry = iterator.next();
            var review = entry.getValue();
            if (review.lastDispatchUs() != 0) continue;
            if (engine.hypothesisCommitted(review.anomaly().targetId())
                    || review.evidenceGeneration() > 0
                    && review.evidenceGeneration() != engine.relinkEvidenceGeneration(review.anomaly().targetId())) {
                iterator.remove();
                continue;
            }
            boolean expired = engine.latestFrameTimeUs() >= review.expiresAtUs();
            var track = engine.relinkTrackSnapshot(review.anomaly().targetId());
            if (expired || ending.containsKey(key) && (track == null || track.trackletIdentity() != null && track.canonicalEntityId() == null)) {
                expire(ctx, review);
                iterator.remove();
                continue;
            }
            if (track == null) continue;
            long observedSinceReview = engine.latestFrameTimeUs() - review.anomaly().eventTimeUs();
            boolean windowClosed = observedSinceReview >= RELINK_EVIDENCE_LOOKAHEAD_US
                    || ending.containsKey(key);
            boolean hasMeasuredWindow = track.lastVisionUs() != null
                    && track.lastVisionUs() - review.anomaly().eventTimeUs() >= 100_000;
            if (!hasMeasuredWindow && !windowClosed) continue;
            var refreshed = review.frozen();
            if (refreshed == null) {
                refreshed = request(review, engine, false);
                var bundle = refreshed.evidenceBundle();
                long collectedUs = bundle.observedAtUs() - review.anomaly().eventTimeUs();
                if (bundle.hypothesis() != null && !relationalCropsReady(bundle, engine.imageWidth(), engine.imageHeight())
                        && collectedUs < RELINK_EVIDENCE_LOOKAHEAD_US && !windowClosed) continue;
                // Raw radar sampling cannot affect whether the relational crops are ready.
                refreshed = new ReviewInput(refreshed.reviewId(), refreshed.attemptId(), refreshed.anomaly(),
                        refreshed.expiresAtUs(), refreshed.candidateVersions(), refreshed.history(),
                        engine.rawRadarSnapshot(refreshed.anomaly()), refreshed.expectedEntityVersions(),
                        null, refreshed.evidenceBundle());
                // Take the frame-bounded snapshot before waiting for an earlier request to finish.
                entry.setValue(new Pending(review.anomaly(), review.id(), review.expiresAtUs(), 0, refreshed,
                        review.evidenceGeneration()));
            }
            if (reviews.values().stream().anyMatch(other -> other.lastDispatchUs() != 0
                    && Objects.equals(other.anomaly().targetId(), review.anomaly().targetId()))) continue;
            var input = new ReviewInput(refreshed.reviewId(), refreshed.attemptId(), refreshed.anomaly(), refreshed.expiresAtUs(),
                    refreshed.candidateVersions(), refreshed.history(), refreshed.rawRadar(), refreshed.expectedEntityVersions(),
                    track, refreshed.evidenceBundle());
            if (!bridge.admit(input)) {
                boolean finalSample = review.anomaly().detail() != null
                        && review.anomaly().detail().startsWith("final_measured_samples=");
                if (ending.containsKey(key) && (!finalSample || !bridge.hasOutstanding(key.f0, key.f1))) {
                    expire(ctx, review);
                    iterator.remove();
                }
                continue;
            }
            entry.setValue(new Pending(review.anomaly(), review.id(), review.expiresAtUs(),
                    Math.max(1, engine.latestFrameTimeUs()), refreshed, review.evidenceGeneration()));
            send(ctx, review.anomaly().type().name(), json.writeValueAsString(input));
        }
    }

    static boolean relationalCropsReady(EvidenceBundle bundle) {
        return relationalCropsReady(bundle, 1920, 1080);
    }

    static boolean relationalCropsReady(EvidenceBundle bundle, int width, int height) {
        if (bundle.crops().stream().filter(crop -> bundle.targetId().equals(crop.targetId())
                && EvidenceBundle.cropGeometry(crop.box(), width, height) > 0).count() < 2) return false;
        return bundle.physics().stream().filter(EvidenceBundle.Physics::compatible).anyMatch(candidate ->
                bundle.crops().stream().anyMatch(crop -> candidate.candidate().equals(crop.targetId())));
    }

    private ReviewInput request(Pending pendingReview, FusionEngine engine, boolean includeRawRadar) throws Exception {
        var event = pendingReview.anomaly();
        String attempt = pendingReview.id() + "-" + event.eventTimeUs();
        long asOf = event.type() == AnomalyEvent.Type.OCCLUSION_RELINK
                ? Math.max(event.eventTimeUs(),
                        Math.min(engine.latestFrameTimeUs(), event.eventTimeUs() + RELINK_EVIDENCE_LOOKAHEAD_US))
                : event.eventTimeUs() + (event.type() == AnomalyEvent.Type.LATE_RADAR ? config.pairingWindowUs : 0);
        var history = EvidenceRingBuffer.nodeCache().read(engine.evidenceKey(), null, asOf);
        var versions = event.type() == AnomalyEvent.Type.OCCLUSION_RELINK
                ? engine.reviewCandidatesFor(event.targetId()) : Map.<String,Long>of();
        if (event.type() == AnomalyEvent.Type.OCCLUSION_RELINK) {
            history = engine.relinkHistory(history, event.targetId(), versions.keySet(), asOf);
        } else if (event.type() == AnomalyEvent.Type.MISSING_EVIDENCE && event.targetId() != null) {
            history = history.stream().filter(e -> event.targetId().equals(e.track().targetId())).toList();
        } else if (event.targetId() != null || event.canonicalEntityId() != null) {
            var relevantIds = new HashSet<String>();
            if (event.targetId() != null) relevantIds.add(event.targetId());
            if (event.canonicalEntityId() != null) relevantIds.add(event.canonicalEntityId());
            if (event.candidateTrackId() != null) relevantIds.add(event.candidateTrackId());
            var grouped = new LinkedHashMap<String, List<EvidenceRingBuffer.Evidence>>();
            for (var entry : history) grouped.computeIfAbsent(entry.track().targetId(), ignored -> new ArrayList<>()).add(entry);
            var compact = new ArrayList<EvidenceRingBuffer.Evidence>();
            int limit = Math.max(16, config.historyPerTarget);
            for (var group : grouped.entrySet()) {
                var rows = group.getValue();
                boolean relevant = relevantIds.contains(group.getKey()) || versions.containsKey(group.getKey())
                        || event.canonicalEntityId() != null && rows.stream()
                        .anyMatch(e -> event.canonicalEntityId().equals(e.track().canonicalEntityId()));
                if (relevant) {
                    compact.addAll(rows.subList(Math.max(0, rows.size() - limit), rows.size()));
                } else {
                    rows.stream().filter(e -> e.frameRef() != null && e.bbox() != null && e.track().missedFrames() == 0)
                            .skip(Math.max(0, rows.stream().filter(e -> e.frameRef() != null && e.bbox() != null && e.track().missedFrames() == 0).count() - 2))
                            .forEach(compact::add);
                }
            }
            compact.sort(Comparator.comparingLong(e -> e.track().eventTimeUs()));
            history = List.copyOf(compact);
        }
        var expectedEntities = new TreeMap<String, Long>();
        for (var entry : history) {
            var track = entry.track();
            if (track.eventTimeUs() <= asOf && track.canonicalEntityId() != null
                    && (Objects.equals(track.targetId(), event.targetId())
                    || Objects.equals(track.canonicalEntityId(), event.canonicalEntityId())
                    || versions.containsKey(track.targetId()))) {
                expectedEntities.merge(track.canonicalEntityId(), track.entityVersion(), Math::max);
            }
        }
        var input = new ReviewInput(pendingReview.id(), attempt, event, pendingReview.expiresAtUs(), versions, history,
                includeRawRadar ? engine.rawRadarSnapshot(event) : List.of(), expectedEntities);
        return new ReviewInput(input.reviewId(), input.attemptId(), event, input.expiresAtUs(), versions, history,
                input.rawRadar(), expectedEntities, null, engine.reviewEvidence(input, asOf));
    }

    static Tuple2<String, String> localAdmissionRefusal(ObjectMapper json, String reviewId, String attemptId,
                                                        long eventTimeUs) throws IOException {
        return Tuple2.of("reviews", json.writeValueAsString(Map.of("reviewId", reviewId, "attemptId", attemptId,
                "status", "conservative", "reason", "slow_lane_full", "eventTimeUs", eventTimeUs)));
    }

    private void drain(Tuple2<String, String> key, FusionEngine engine, Context ctx,
                       Collector<Tuple2<String, String>> out) throws Exception {
        String result;
        while ((result = bridge.pollReviewResult(key.f0, key.f1)) != null) {
            var row = (com.fasterxml.jackson.databind.node.ObjectNode) json.readTree(result);
            var audit = row.path("review");
            if (!"phase2_shadow_v1".equals(audit.path("policy").asText())) send(ctx, "RESULT", result);
            else publishShadow(key, engine, row.path("attemptId").asText(), audit, ctx, out);
            if (!row.hasNonNull("command")) {
                String attempt = row.path("attemptId").asText();
                var reviews = pending.get(key);
                if (reviews != null) reviews.values().removeIf(review ->
                        (review.id() + "-" + review.anomaly().eventTimeUs()).equals(attempt));
            }
        }
        var run = run(key);
        if (engine != null) {
            for (var request : engine.revisionLedger().pendingRequests()) {
                var receipt = compatibleExternal(run, request.command());
                if (receipt != null && (RevisionReceipt.REJECTED.equals(receipt.status())
                        || RevisionReceipt.EXPIRED.equals(receipt.status()))) {
                    engine.absorbReceipt(request.command(), receipt, outputs(out, null, ctx));
                }
            }
        }
        var future = run.future;
        while (engine != null && !future.isEmpty() && future.firstKey() <= effectiveEventTimeUs(key, engine)) {
            for (var sub : future.pollFirstEntry().getValue()) processSubmission(key, engine, sub, ctx, out);
        }
        RevisionTransport.Submission submission;
        while ((submission = bridge.pollRevision(key.f0, key.f1)) != null) {
            var reviews = pending.get(key);
            String completedAttempt = submission.reviewId();
            if (reviews != null) reviews.values().removeIf(review ->
                    (review.id() + "-" + review.anomaly().eventTimeUs()).equals(completedAttempt));
            if (submission.command() == null) {
                if (submission.observation() != null) {
                    var audit = json.readTree(submission.observation());
                    if (audit != null && "phase2_shadow_v1".equals(audit.path("policy").asText()))
                        publishShadow(key, engine, completedAttempt, audit, ctx, out);
                }
                bridge.complete(key.f0, key.f1, submission.reviewId());
                continue;
            }
            if (engine != null && engine.acceptsClip(submission.command().clipId()) && ending.get(key) == null
                    && submission.command().eventTimeUs() > effectiveEventTimeUs(key, engine)) {
                future.computeIfAbsent(submission.command().eventTimeUs(), ignored -> new ArrayList<>()).add(submission);
                continue;
            }
            processSubmission(key, engines.get(key), submission, ctx, out);
        }
        if (engine != null) dispatchRelinks(key, engine, ctx);
        var end = ending.get(key);
        if (end != null && !bridge.hasOutstanding(key.f0, key.f1) && pending.getOrDefault(key, Map.of()).isEmpty()) {
            while (!future.isEmpty()) for (var sub : future.pollFirstEntry().getValue())
                processSubmission(key, engines.get(key), sub, ctx, out);
            var reviews = pending.get(key);
            if (reviews != null) for (var review : reviews.values()) expire(ctx, review);
            release(key, engines.get(key));
            bridge.clipFinished(key.f0, key.f1, end.clipId());
        }
    }

    private void publishShadow(Tuple2<String, String> key, FusionEngine engine, String attempt,
                               com.fasterxml.jackson.databind.JsonNode audit, Context ctx,
                               Collector<Tuple2<String, String>> out) throws Exception {
        if (!key.f0.equals(audit.path("scenario_id").asText()) || !key.f1.equals(audit.path("run_id").asText())
                || !attempt.equals(audit.path("attempt_id").asText())) return;
        var shadow = run(key);
        if (shadow.shadowObserved == null) shadow.shadowObserved = new LinkedHashMap<>();
        long now = effectiveEventTimeUs(key, engine);
        shadow.shadowObserved.values().removeIf(time -> now - time > config.historyHorizonUs);
        if (shadow.shadowObserved.putIfAbsent(attempt, now) != null) return;
        if (shadow.shadowObserved.size() > 512) shadow.shadowObserved.remove(shadow.shadowObserved.keySet().iterator().next());
        var row = (com.fasterxml.jackson.databind.node.ObjectNode) audit.deepCopy();
        boolean currentClip = engine != null && engine.acceptsClip(row.path("clip_id").asText());
        String target = row.path("target_id").asText(null), hypothesis = row.path("hypothesis_id").asText(null);
        long deadline = row.path("valid_until_us").asLong();
        if (row.has("suggestion")) {
            var topology = new TreeMap<String, EvidenceBundle.AdvisoryMember>();
            var snapshot = row.path("advisory_topology").fields();
            while (snapshot.hasNext()) {
                var member = snapshot.next();
                topology.put(member.getKey(), json.treeToValue(member.getValue(), EvidenceBundle.AdvisoryMember.class));
            }
            if (!currentClip || !engine.advisoryStillCurrent(target, hypothesis, deadline, now, topology)) {
                row.remove("suggestion");
                row.put("reason", "stale_authority_snapshot").put("decision", "ABSTAIN");
            }
        }
        var vlm = row.withObjectProperty("vlm");
        var versions = new TreeMap<String, Long>();
        row.path("expected_entity_versions").fields().forEachRemaining(e -> versions.put(e.getKey(), e.getValue().asLong()));
        var trackVersions = new TreeMap<String, Long>();
        row.path("expected_track_versions").fields().forEachRemaining(e -> trackVersions.put(e.getKey(), e.getValue().asLong()));
        boolean localSupportApplied = false;
        if ("local_multicue".equals(vlm.path("evidence_source").asText()) && currentClip) {
            String candidate = vlm.path("candidate_tracklet_id").asText();
            localSupportApplied = engine.acceptLocalVisualEvidence(target, candidate, hypothesis,
                    row.path("generation").asLong(), row.path("candidate_graph_epoch").asLong(), deadline, now,
                    versions, trackVersions, vlm.path("confidence").asDouble(-1),
                    vlm.path("similarity_spread").asDouble(Double.POSITIVE_INFINITY),
                    vlm.path("usable_pairs").asInt(), outputs(out, null, ctx, System.currentTimeMillis() * 1_000L, now));
            row.putObject("local_visual_closure").put("accepted", localSupportApplied)
                    .put("candidate_tracklet_id", candidate).put("committed", localSupportApplied
                            && (engine.hypothesisCommitted(target)));
        }
        if (!localSupportApplied && !"uninformative".equals(vlm.path("verdict").asText())) {
            if (!currentClip || !engine.reviewStillCurrent(target, hypothesis, row.path("generation").asLong(),
                    row.path("candidate_graph_epoch").asLong(), deadline, now, versions, trackVersions)) {
                row.set("model_vlm_result", vlm.deepCopy());
                vlm.put("verdict", "uninformative").putNull("confidence").put("reason", "stale_authority_snapshot");
                vlm.putArray("visible_cues");
            }
        }
        row.put("authority_checked", true).put("decision_visible_at_us", now);
        var envelope = json.createObjectNode().put("attemptId", attempt).put("scenarioId", key.f0).put("runId", key.f1)
                .putNull("command");
        envelope.set("review", row);
        send(ctx, "RESULT", json.writeValueAsString(envelope));
    }

    private void processSubmission(Tuple2<String, String> key, FusionEngine engine,
                                   RevisionTransport.Submission submission, Context ctx,
                                   Collector<Tuple2<String, String>> out) throws Exception {
        RevisionCommand command = submission.command();
        RevisionReceipt receipt = resolveReceipt(key, engine, command, out, ctx, true);
        if (RevisionReceipt.WAITING.equals(receipt.status())) {
            run(key).waitingAttempts.computeIfAbsent(FusionEngine.revisionKey(command), ignored -> new LinkedHashSet<>())
                    .add(submission.reviewId());
        }
        emitReceipt(key, receipt, Set.of(submission.reviewId()), ctx, out);
    }

    private void emitReceipt(Tuple2<String, String> key, RevisionReceipt receipt, Set<String> attempts, Context ctx,
                             Collector<Tuple2<String, String>> out) throws Exception {
        out.collect(Tuple2.of("receipts", json.writeValueAsString(receipt)));
        if (RevisionReceipt.APPLIED.equals(receipt.status()) || "duplicate".equals(receipt.status())
                || RevisionReceipt.ROLLED_BACK.equals(receipt.status())) {
            var reviews = pending.get(key);
            if (reviews != null) reviews.remove(receipt.commandId());
        }
        if (ctx != null && bridge != null) for (String attempt : attempts) {
            send(ctx, "RECEIPT", json.writeValueAsString(Map.of("attemptId", attempt,
                    "reviewId", receipt.commandId(), "receipt", receipt)));
        }
    }

    private RevisionReceipt resolveReceipt(Tuple2<String, String> key, FusionEngine engine, RevisionCommand command,
                                           Collector<Tuple2<String, String>> out, Context ctx, boolean rejectIfClosed) throws Exception {
        var run = run(key);
        boolean explicit = FusionEngine.hasRevisionId(command);
        var history = engine == null ? run.closed : engine;
        var external = compatibleExternal(run, command);
        if (explicit && history != null) {
            var byRevision = run.external.get("revision:" + command.revisionId());
            if (byRevision != null && history.replayReceipt(command) == null
                    && (byRevision.eventTimeUs() != command.eventTimeUs()
                    || !Objects.equals(byRevision.clipId(), command.clipId())
                    || !Objects.equals(byRevision.targetId(), command.targetId()))) {
                return new RevisionReceipt(key.f0, key.f1, command.clipId(), command.commandId(), command.targetId(),
                        command.eventTimeUs(), run.latestEvent, RevisionReceipt.REJECTED, "revision_id_conflict", null,
                        command.revisionId(), command.scope(), List.of(), Map.of(), Map.of(), command.evidenceRef(),
                        command.rollbackOf(), true);
            }
            var replay = history.replayReceipt(command);
            if (replay != null) {
                return "duplicate".equals(replay.status()) && external != null && isCommitted(external)
                        ? checkpointDuplicate(command, external, run.latestEvent) : replay;
            }
        }
        String legacyKey = receiptKey(key.f0, key.f1, command.commandId());
        String timeKey = receiptTimeKey(key.f0, key.f1, command.commandId(), command.eventTimeUs());
        if (!explicit && legacyAppliedKeys.contains(legacyKey))
            return checkpointDuplicate(command, null, Math.max(run.latestEvent, legacyReplayTime));
        var settled = explicit ? null : settledByCommandTime.get(timeKey);
        if (settled != null) return checkpointDuplicate(command, settled, run.latestEvent);

        boolean canExecute = engine != null && engine.acceptsClip(command.clipId());
        if (external != null && !RevisionReceipt.WAITING.equals(external.status())) {
            boolean committed = isCommitted(external);
            if (!committed) {
                if (explicit && history != null) history.absorbReceipt(command, external, outputs(out, null, ctx));
                return external;
            }
            if (canExecute) {
                var local = engine.submit(command, explicit ? outputs(out, null, ctx) : NOOP_OUTPUTS);
                if (!isCommitted(local) && !"duplicate".equals(local.status())) {
                    return !explicit && "target_not_live".equals(local.reason())
                            ? new RevisionReceipt(command.scenarioId(), command.runId(), command.clipId(), command.commandId(),
                                    command.targetId(), command.eventTimeUs(), local.emittedAtUs(), RevisionReceipt.WAITING,
                                    "awaiting_dependencies", null) : local;
                }
                if (!explicit) rememberLegacyReceipt(external);
                return checkpointDuplicate(command, external, run.latestEvent);
            }
        }
        if (!canExecute) return rejectIfClosed ? new RevisionReceipt(key.f0, key.f1, command.clipId(), command.commandId(),
                command.targetId(), command.eventTimeUs(), command.eventTimeUs(), "rejected", "clip_closed", null,
                command.revisionId(), command.scope(), List.of(), Map.of(), Map.of(), command.evidenceRef(), command.rollbackOf(), true) : null;
        var receipt = engine.submit(command, outputs(out, null, ctx));
        if (!explicit && (isCommitted(receipt) || RevisionReceipt.REJECTED.equals(receipt.status()))) rememberLegacyReceipt(receipt);
        return receipt;
    }

    private static RevisionReceipt compatibleExternal(RunState run, RevisionCommand command) {
        var receipt = run.external.get(FusionEngine.hasRevisionId(command) ? "revision:" + command.revisionId()
                : legacyExternalKey(command.commandId(), command.eventTimeUs()));
        return receipt != null && receipt.eventTimeUs() == command.eventTimeUs()
                && Objects.equals(receipt.clipId(), command.clipId()) && Objects.equals(receipt.targetId(), command.targetId())
                ? receipt : null;
    }

    private static boolean isCommitted(RevisionReceipt receipt) {
        return RevisionReceipt.APPLIED.equals(receipt.status()) || RevisionReceipt.ROLLED_BACK.equals(receipt.status());
    }

    private void expire(Context ctx, Pending review) throws Exception {
        send(ctx, "EXPIRE", json.writeValueAsString(Map.of("reviewId", review.id(), "eventTimeUs", review.expiresAtUs())));
    }

    private void send(Context ctx, String type, String body) throws Exception {
        var key = ctx.getCurrentKey();
        ctx.output(REVIEWS, Tuple3.of(key.f0, key.f1, json.writeValueAsString(Map.of("kind", type, "body", body))));
    }

    private void release(Tuple2<String, String> key, FusionEngine engine) {
        ending.remove(key);
        pending.remove(key);
        engines.remove(key);
        var run = run(key);
        run.closed = engine;
        run.historicalEvidence.put(engine.evidenceKey(), run.latestEvent);
    }
    /** Stage 2 calls this on the operator thread after routing to the same (scenarioId, runId). */
    public boolean applyRevisionCommand(RevisionCommand command, Collector<Tuple2<String, String>> out) throws Exception {
        var key = Tuple2.of(command.scenarioId(), command.runId());
        var receipt = resolveReceipt(key, engines.get(key), command, out, null, false);
        if (receipt == null) return false;
        if (RevisionReceipt.WAITING.equals(receipt.status())) {
            run(key).waitingAttempts.computeIfAbsent(FusionEngine.revisionKey(command), ignored -> new LinkedHashSet<>());
        }
        emitReceipt(key, receipt, Set.of(), null, out);
        return isCommitted(receipt) || "duplicate".equals(receipt.status()) || RevisionReceipt.WAITING.equals(receipt.status());
    }

    @Override
    public void close() throws Exception {
        if (bridge instanceof AutoCloseable closeable) closeable.close();
        if (engines != null) engines.values().forEach(engine -> EvidenceRingBuffer.nodeCache().clear(engine.evidenceKey()));
        if (runs != null) runs.values().forEach(run -> run.historicalEvidence.keySet().forEach(EvidenceRingBuffer.nodeCache()::clear));
        if (engines != null) engines.clear();
    }

    private FusionEngine.Outputs outputs(Collector<Tuple2<String, String>> out, List<AnomalyEvent> anomalies, Context ctx) {
        return outputs(out, anomalies, ctx, null, null);
    }

    private FusionEngine.Outputs outputs(Collector<Tuple2<String, String>> out, List<AnomalyEvent> anomalies,
                                         Context ctx, Long inputWallUs, Long inputEventUs) {
        return new FusionEngine.Outputs() {
            private void emit(String stream, Object event) throws Exception {
                out.collect(Tuple2.of(stream, json.writeValueAsString(event)));
            }
            private void emitRisk(String stream, FastSinkEvent alert) throws Exception {
                if (!captureOperationalTiming) { emit(stream, alert); return; }
                com.fasterxml.jackson.databind.node.ObjectNode event = json.valueToTree(alert);
                var clock = event.putObject("alert_timing");
                clock.put("fusion_input_wall_us", inputWallUs).put("fusion_input_event_us", inputEventUs);
                clock.put("fusion_emit_wall_us", System.currentTimeMillis() * 1_000L);
                emit(stream, event);
            }
            public void urgent(FastSinkEvent alert) throws Exception { emitRisk("fast", alert); }
            public void provisionalRisk(FastSinkEvent alert) throws Exception { emitRisk("risk", alert); }
            public void tracks(FrameTracks frame) throws Exception {
                if (frameJournal == null) emit("tracks", frame);
                else out.collect(Tuple2.of(FrameJournalCodec.STREAM, frameJournal.encode(frame)));
            }
            public void anomaly(AnomalyEvent anomaly) throws Exception {
                emit("anomalies", anomaly);
                if (bridge != null && bridge.reviewsEnabled() && anomalies != null) anomalies.add(anomaly);
            }
            public void relinkReview(AnomalyEvent anomaly) throws Exception {
                if (bridge != null && bridge.reviewsEnabled() && anomalies != null) anomaly(anomaly);
            }
            public void update(SlowSinkEvent update) throws Exception {
                emit("updates", update);
                var receipt = update.revisionReceipt();
                if (receipt == null || !receipt.finalized()) return;
                var key = Tuple2.of(receipt.scenarioId(), receipt.runId());
                var run = run(key);
                String id = explicit(receipt) ? receipt.revisionId() : receipt.commandId();
                var attempts = run.waitingAttempts.remove(id);
                if (attempts == null) return;
                var external = run.external.get(externalKey(receipt));
                emitReceipt(key, external != null && isCommitted(receipt) && isCommitted(external) ? external : receipt,
                        attempts, ctx, out);
            }
        };
    }
}
