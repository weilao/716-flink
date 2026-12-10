package org.example.marine.embedded;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.LinkedHashMap;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.common.operators.MailboxExecutor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.runtime.checkpoint.CheckpointOptions;
import org.apache.flink.runtime.state.CheckpointStreamFactory;
import org.apache.flink.runtime.state.VoidNamespace;
import org.apache.flink.streaming.api.operators.*;
import org.apache.flink.streaming.api.operators.legacy.YieldingOperatorFactory;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;

class QwenOperator extends AbstractStreamOperator<String>
        implements OneInputStreamOperator<String,String>, BoundedOneInput {
    static final class Factory extends AbstractStreamOperatorFactory<String>
            implements OneInputStreamOperatorFactory<String,String>, YieldingOperatorFactory<String> {
        final String config, version;
        Factory(String config, String version) { this.config = config; this.version = version; }
        @Override @SuppressWarnings("unchecked")
        public <T extends StreamOperator<String>> T createStreamOperator(StreamOperatorParameters<String> p) {
            return (T) new QwenOperator(p, getMailboxExecutor(), config, version);
        }
        @Override public Class<? extends StreamOperator> getStreamOperatorClass(ClassLoader ignored) {
            return QwenOperator.class;
        }
    }

    private final String config, version;
    private final transient MailboxExecutor mail;
    private transient ScheduledExecutorService worker;
    private transient ScheduledFuture<?> idleMaintenance;
    private transient NativeSession session;
    private transient ReportDatabaseSink recoveryStore;
    private transient HttpClient recoveryClient;
    transient ValueState<String> input, tokens, kvMeta;
    transient ValueState<byte[]> kv;
    transient ValueState<Boolean> published;
    transient ArrayDeque<String> restored;
    private transient LinkedHashMap<String,BatchRequestDecode.Stage> active;
    private transient BatchRequestDecode batch;
    private transient boolean batchStarted;
    int capacity;
    private transient boolean requestRecovery;
    private transient boolean independentProgress;
    private transient ConcurrentLinkedQueue<String> progressTerminals;
    private boolean saveKv;
    private boolean vllm;
    private boolean mixedInputs;
    private int segment;
    private String kvDirectory;
    private long pauseTimeoutMs;
    private transient SingleRequestDecode single;
    private boolean incrementalKv;
    private int maxKvParts;
    private transient AsyncKvCheckpointFiles asyncFiles;
    private transient ConcurrentHashMap<Long,AsyncCut> asyncCuts;
    private transient ConcurrentHashMap<StageId,IncrementalHistory> histories;
    transient ValueState<String> completedStage;

    // The task thread records checkpoint candidates. The native worker may select a
    // frozen baseline while Flink's persistence threads finish the previous cut.
    record StageId(String request, String stage) {
        StageId(SingleRequestDecode.Identity id) { this(id.request(), id.stage()); }
    }

    static final class IncrementalHistory {
        private record Candidate(String descriptor, boolean asyncBaseline) {}
        @FunctionalInterface
        interface Pin { boolean tryPin(long checkpoint, String descriptor) throws java.io.IOException; }

        private final java.util.NavigableMap<Long,Candidate> candidates = new java.util.TreeMap<>();
        private long latestCompletion = -1;
        volatile String committed;

        void candidate(long checkpoint, String descriptor) {
            candidate(checkpoint, descriptor, false);
        }

        synchronized void candidate(long checkpoint, String descriptor, boolean asyncBaseline) {
            if (checkpoint > latestCompletion)
                candidates.put(checkpoint, new Candidate(descriptor, asyncBaseline));
        }

        synchronized String asyncParent(long checkpoint, Pin pin) throws java.io.IOException {
            for (var entry : candidates.headMap(checkpoint, false).descendingMap().entrySet()) {
                Candidate parent = entry.getValue();
                if (parent.asyncBaseline && pin.tryPin(entry.getKey(), parent.descriptor)) return parent.descriptor;
            }
            return committed;
        }

        synchronized boolean complete(long checkpoint) {
            if (checkpoint <= latestCompletion) return false;
            latestCompletion = checkpoint;
            Candidate candidate = candidates.get(checkpoint);
            if (candidate != null) committed = candidate.descriptor;
            candidates.headMap(checkpoint, true).clear();
            return candidate != null;
        }

        synchronized void abort(long checkpoint) { candidates.remove(checkpoint); }
    }

    private static final class AsyncCut {
        final AsyncKvCheckpointFiles.Ticket ticket;
        volatile boolean frozen;
        AsyncCut(AsyncKvCheckpointFiles.Ticket ticket) { this.ticket = ticket; }
    }
    private record Member(SingleRequestDecode.Identity id, String tokens) {}

    QwenOperator(StreamOperatorParameters<String> p, MailboxExecutor mail, String config, String version) {
        super(p);
        this.config = config;
        this.version = version;
        this.mail = mail;
    }

    static boolean requestRecovery(JsonNode config) {
        if (!config.has("recoveryMode")) return false;
        JsonNode mode = config.get("recoveryMode");
        if ("request".equals(mode.textValue()) || "independent_kv".equals(mode.textValue())) return true;
        if ("token_kv".equals(mode.textValue())) return false;
        throw new IllegalArgumentException("recoveryMode must be request, independent_kv or token_kv");
    }

    boolean requestRecovery() { return requestRecovery; }
    boolean restartWork(JsonNode request) { return requestRecovery; }
    boolean restartActive(String key) { return requestRecovery; }
    boolean needsPerWorkKv() { return false; }

    static void validateIncrementalConfig(JsonNode c, int slots) {
        if (!c.path("incrementalKv").asBoolean()) return;
        boolean vllmBackend = "vllm".equals(c.path("inferenceBackend").asText());
        if (!c.path("saveKv").asBoolean() || c.path("kvSnapshotDirectory").asText("").isBlank()
                || !"embedded".equals(c.path("modelRoute").asText("embedded"))
                || c.path("vllmPhotoInput").asBoolean() || !c.path("mmproj").asText("").isEmpty()) {
            throw new IllegalArgumentException("incrementalKv requires saveKv, an external KV directory and an embedded text or mixed-input backend");
        }
        if (slots > 1 && !vllmBackend)
            throw new IllegalArgumentException("Multi-slot incremental KV requires vLLM");
        int parts = c.path("kvSnapshotMaxParts").asInt(64);
        if (vllmBackend && (parts < 1 || parts > AsyncKvCheckpointFiles.MAX_PARTS))
            throw new IllegalArgumentException("kvSnapshotMaxParts must be between 1 and " + AsyncKvCheckpointFiles.MAX_PARTS);
    }

    @Override public void open() throws Exception {
        super.open();
        ObjectNode c = (ObjectNode) EmbeddedJob.JSON.readTree(config);
        requestRecovery = requestRecovery(c);
        boolean independent = independentProgress = "independent_kv".equals(c.path("recoveryMode").asText());
        if (independent && (!c.path("desktopVisual").asBoolean() || c.path("qwenParallelism").asInt(1) != 1
                || !"vllm".equals(c.path("inferenceBackend").asText()) || !"embedded".equals(c.path("modelRoute").asText())
                || c.path("qwenProgressDirectory").asText("").isBlank())) {
            throw new IllegalArgumentException("independent_kv requires a single embedded vLLM desktop decoder and qwenProgressDirectory");
        }
        // Preserve the configured decode cadence when only the recovery granularity changes.
        boolean stepOnce = c.path("saveKv").asBoolean() || (requestRecovery && !c.has("segmentTokens"));
        segment = stepOnce || independent ? 1 : c.required("segmentTokens").asInt();
        boolean suppressKv = requestRecovery && !needsPerWorkKv();
        if (suppressKv) {
            // The native runtime still owns its ordinary decoding/prefix cache. It needs
            // neither an external KV connector nor staging buffers for request replay.
            c.put("saveKv", false).put("incrementalKv", false).put("asyncKvSnapshot", false);
            c.remove("kvUploadVerifyMode");
        }
        saveKv = c.path("saveKv").asBoolean();
        vllm = "vllm".equals(c.path("inferenceBackend").asText());
        mixedInputs = c.path("vllmMixedInput").asBoolean(false);
        kvDirectory = c.path("kvSnapshotDirectory").asText("");
        capacity = EmbeddedJob.batchSlots(c);
        c.put("batchSlots", capacity);
        incrementalKv = c.path("incrementalKv").asBoolean(false);
        boolean async = c.path("asyncKvSnapshot").asBoolean(false);
        String localStaging=System.getenv("FLINK_DECODER_STAGING");
        if (async && localStaging!=null) c.put("kvSnapshotStagingDirectory",localStaging);
        if (!async && !"readback".equals(c.path("kvUploadVerifyMode").asText("readback")))
            throw new IllegalArgumentException("kvUploadVerifyMode=server-sha256 requires asyncKvSnapshot");
        validateIncrementalConfig(c, capacity);
        pauseTimeoutMs = c.path("checkpointPauseTimeoutMs").asLong(120000);
        if (pauseTimeoutMs <= 0) throw new IllegalArgumentException("checkpointPauseTimeoutMs must be positive");
        if (async) {
            if (!saveKv || !vllm || capacity < 1 || kvDirectory.isBlank()) {
                throw new IllegalArgumentException("asyncKvSnapshot requires vLLM, saveKv=true and a KV snapshot directory");
            }
            maxKvParts = c.path("kvSnapshotMaxParts").asInt(64);
            var env = getContainingTask().getEnvironment();
            var staging = java.nio.file.Path.of(c.path("kvSnapshotStagingDirectory")
                    .asText(System.getProperty("java.io.tmpdir")));
            var verifier = KvUploadVerifier.configure(c,env.getTaskManagerInfo().getConfiguration().toMap(),
                    AsyncKvCheckpointFiles.address(kvDirectory).toUri(),pauseTimeoutMs);
            long globalTimeoutMs = c.path("checkpointTimeoutMs").asLong(env.getJobConfiguration()
                    .get(org.apache.flink.configuration.CheckpointingOptions.CHECKPOINTING_TIMEOUT).toMillis());
            asyncFiles = new AsyncKvCheckpointFiles(kvDirectory, staging, env.getJobID().toString(),
                    getOperatorID().toString(), env.getTaskInfo().getIndexOfThisSubtask(),
                    env.getExecutionId().toString(), pauseTimeoutMs, incrementalKv, verifier, globalTimeoutMs);
            asyncCuts = new ConcurrentHashMap<>();
        }
        // Only the native engine needs KV capture in independent mode. The
        // Flink task retains input state and never reserves a checkpoint cut.
        if (independent) {
            c.put("saveKv", true).put("asyncKvSnapshot", true);
            progressTerminals = new ConcurrentLinkedQueue<>();
        }
        boolean nativeMaintenance = async || independent;
        active = new LinkedHashMap<>();
        histories = new ConcurrentHashMap<>();
        restored = new ArrayDeque<>();
        initializeDecodeState();
        for (String key : restored) {
            selectDecodeKey(key);
            if (restartWork(EmbeddedJob.JSON.readTree(input.value()))) clearDecodeState();
        }
        worker = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread thread = new Thread(r, "qwen-inference");
            thread.setDaemon(true);
            return thread;
        });
        var taskEnv=getContainingTask().getEnvironment();
        String localAudit=System.getenv("FLINK_DECODER_BATCH_AUDIT");
        if (localAudit!=null) c.put("batchAuditFile",localAudit);
        LOG.info("qwen_placement subtask={} tm={} pid={} gpu={} model={}",
                taskEnv.getTaskInfo().getIndexOfThisSubtask(),taskEnv.getTaskManagerInfo().getConfiguration().toMap().get("taskmanager.resource-id"),
                ProcessHandle.current().pid(),System.getenv("FLINK_DECODER_GPU_UUID"),c.path("modelSha256").asText());
        String nativeConfig = c.toString();
        session = worker.submit(() -> new NativeSession("qwen", nativeConfig)).get();
        if (nativeMaintenance && capacity == 1) {
            // This runs on the native owner when it would otherwise be idle.
            // While a stage is running, its step polls the same GPU release queue.
            idleMaintenance = worker.scheduleWithFixedDelay(() -> {
                try { drainProgressTerminals(); session.call("poll_async"); }
                catch (RuntimeException error) {
                    mail.execute(() -> { throw error; }, "fail Qwen KV release maintenance");
                    throw error;
                }
            }, 25, 25, TimeUnit.MILLISECONDS);
        }
        if (capacity > 1) {
            batch = new BatchRequestDecode(new BatchRequestDecode.Engine() {
                public String start(String raw, String prefix, byte[] bytes, String meta) throws Exception {
                    return startNative(raw, prefix, bytes, meta);
                }
                public JsonNode step() throws Exception {
                    drainProgressTerminals();
                    return EmbeddedJob.JSON.readTree((String) session.call("step", segment));
                }
                public SingleRequestDecode.Boundary freeze(SingleRequestDecode.Identity id, long checkpoint, String prefix) throws Exception {
                    return freezeNative(id, checkpoint, prefix);
                }
                public List<SingleRequestDecode.Boundary> freezeAll(List<BatchRequestDecode.Stage> stages, long checkpoint) throws Exception {
                    if (!async || stages.isEmpty()) return BatchRequestDecode.Engine.super.freezeAll(stages, checkpoint);
                    return freezeAsync(checkpoint, stages.stream().map(s -> new Member(s.id, s.selected.toString())).toList());
                }
                public boolean managesCopyReferences() { return nativeMaintenance; }
                public void maintain() {
                    drainProgressTerminals();
                    if (nativeMaintenance) session.call("poll_async");
                }
                public boolean canStart(String request, String prefix) { return canAdmit(request, prefix); }
            }, result -> mail.execute(() -> consumeBatch(result), "complete Qwen batch stage"),
               error -> mail.execute(() -> { throw new IllegalStateException("Qwen batch worker failed", error); }, "fail Qwen batch"));
        }
        mail.execute(this::fillRestored, "resume Qwen requests");
    }

    void progressTerminalCommitted(String requestId) {
        if (progressTerminals != null) progressTerminals.add(requestId);
    }

    private void drainProgressTerminals() {
        if (progressTerminals == null || progressTerminals.isEmpty()) return;
        var keys = EmbeddedJob.JSON.createArrayNode();
        for (String key; (key = progressTerminals.poll()) != null;) keys.add(key);
        session.call("progress_terminal_committed", keys.toString());
    }

    void initializeDecodeState() throws Exception {
        input = getPartitionedState(new ValueStateDescriptor<>("qwen-input-v1", String.class));
        tokens = getPartitionedState(new ValueStateDescriptor<>("qwen-tokens-v1", String.class));
        kv = getPartitionedState(new ValueStateDescriptor<>("qwen-kv-v1", byte[].class));
        kvMeta = getPartitionedState(new ValueStateDescriptor<>("qwen-kv-meta-v1", String.class));
        published = getPartitionedState(new ValueStateDescriptor<>("qwen-published-v1", Boolean.class));
        completedStage = getPartitionedState(new ValueStateDescriptor<>("qwen-completed-stage-v1", String.class));
        try (var keys = this.<String>getKeyedStateBackend().getKeys("qwen-input-v1", VoidNamespace.INSTANCE)) {
            keys.forEach(restored::add);
        }
    }

    void selectDecodeKey(String id) throws Exception { setCurrentKey(id); }

    int activeCount() { return single != null ? 1 : active.size(); }

    boolean decoding() { return activeCount() != 0; }

    void fillRestored() throws Exception {
        while (activeCount() < capacity && !restored.isEmpty()) resumePending(restored.removeFirst());
        schedule();
    }

    void resumePending(String id) throws Exception {
        selectDecodeKey(id);
        String request = input.value();
        if (independentProgress) LOG.info("qwen_independent_resume_input request={} tokens={} kv={} kv_meta={}",
                id,tokens.value()!=null,kv.value()!=null,kvMeta.value()!=null);
        JsonNode options = EmbeddedJob.JSON.readTree(config);
        if (options.has("resultEndpoint")) {
            // Created lazily for restored single-stage DB jobs. The two-stage report
            // operator overrides this hook and uses its own first-write delivery client.
            if (recoveryStore == null) {
                int timeout = options.path("deliveryTimeoutMs").asInt(5000);
                recoveryStore = new ReportDatabaseSink(options.required("resultEndpoint").asText(),
                        timeout, options.path("deliveryAttempts").asInt(3));
                recoveryClient = HttpClient.newBuilder().connectTimeout(Duration.ofMillis(timeout)).build();
            }
            JsonNode committed = recoveryStore.lookup(recoveryClient, id);
            if (!committed.isNull()) {
                JsonNode raw = EmbeddedJob.JSON.readTree(request);
                if (!committed.isObject() || !id.equals(committed.path("requestId").asText())
                        || !raw.required("generationVersion").equals(committed.path("generationVersion"))
                        || !raw.required("snapshotId").equals(committed.path("snapshotId"))
                        || !raw.required("imageId").equals(committed.path("imageId"))) {
                    throw new IllegalStateException("Committed observation differs from restored input " + id);
                }
                emit((ObjectNode) committed);
                input.clear();
                clearDecodeState();
                LOG.info("qwen_replay_committed request={}", id);
                return;
            }
        }
        begin(id, request);
    }

    void begin(String id) throws Exception {
        selectDecodeKey(id);
        begin(id, input.value());
    }

    // The caller selected this key. A report can supply its transient phase prompt here.
    void begin(String id, String request) throws Exception {
        JsonNode raw = EmbeddedJob.JSON.readTree(request);
        if (!version.equals(raw.path("generationVersion").asText())) {
            throw new IllegalStateException("Checkpoint generation configuration differs");
        }
        boolean restart = restartWork(raw);
        String storedPrefix = restart ? null : tokens.value();
        String prefix = storedPrefix == null ? "[]" : storedPrefix;
        byte[] bytes = saveKv && !restart ? kv.value() : null;
        String meta = restart ? null : kvMeta.value();
        String rid = raw.required("requestId").asText();
        var identity = new SingleRequestDecode.Identity(id, rid, raw.path("phaseRequestId").asText(rid));
        if (incrementalKv && histories.putIfAbsent(new StageId(identity), new IncrementalHistory()) != null) {
            throw new IllegalStateException("Duplicate incremental KV stage " + identity);
        }
        if (capacity == 1) {
            beginSingle(identity, request, prefix, bytes, meta);
            return;
        }
        var stage = new BatchRequestDecode.Stage(identity, (ArrayNode) EmbeddedJob.JSON.readTree(prefix), meta, bytes);
        JsonNode pending = completedResult(identity);
        if (active.size() >= capacity || active.putIfAbsent(id, stage) != null) {
            throw new IllegalStateException("No free request slot for " + identity);
        }
        LOG.info("qwen_stage_submit stage={} prefix={}", identity.stage(), stage.selected.size());
        batch.submit(stage, request, pending);
        schedule();
    }

    private String startNative(String request, String prefix, byte[] bytes, String meta) throws Exception {
        try {
            return startWithSnapshot(request, prefix, bytes, meta);
        } catch (IncrementalKvFiles.UnusableObject e) {
            if (!vllm) throw e;
            LOG.warn("qwen_kv_download_failed reason={}", e.getMessage());
            // Preserve the descriptor so the engine still verifies the binding
            // to the model, request, phase, input and confirmed token prefix.
            return (String) session.call("start", request, prefix, null, meta);
        }
    }

    private String startWithSnapshot(String request, String prefix, byte[] bytes, String meta) throws Exception {
        JsonNode saved = meta == null ? null : EmbeddedJob.JSON.readTree(meta);
        if (saveKv && saved != null && saved.has("asyncKvManifest")) {
            String status = AsyncKvCheckpointFiles.restore(session, request, prefix, saved);
            if (incrementalKv && asyncFiles != null && saved.path("asyncKvVersion").asInt() == 2 && status.isEmpty()) {
                restoreParent(request, saved, meta);
            }
            return status;
        }
        if (saveKv && saved != null && saved.has("parts")) {
            if (!vllm && !incrementalKv)
                throw new IllegalStateException("Restoring llama.cpp range snapshots requires incrementalKv=true");
            String status = IncrementalKvFiles.restore(session, request, prefix, saved, meta);
            // The restored managed state is globally committed. A token-replay
            // fallback must never publish the unusable chain as a future parent.
            if (incrementalKv && asyncFiles == null && status.isEmpty()) restoreParent(request, saved, meta);
            return status;
        }
        if (saveKv && saved != null && saved.has("blob")) {
            var local = java.nio.file.Files.createTempFile("qwen-import-", ".kv");
            try {
                var blob = new org.apache.flink.core.fs.Path(saved.required("blob").asText());
                IncrementalKvFiles.download(blob, local);
                return (String) session.call("start", request, prefix, local.toString(), meta);
            } finally { java.nio.file.Files.deleteIfExists(local); }
        }
        return (String) session.call("start", request, prefix, bytes, meta);
    }

    private void restoreParent(String request, JsonNode saved, String meta) throws Exception {
        JsonNode raw = EmbeddedJob.JSON.readTree(request);
        String rid = raw.required("requestId").asText();
        StageId stage = new StageId(rid, raw.path("phaseRequestId").asText(rid));
        IncrementalHistory history = histories.get(stage);
        if (history == null) {
            throw new IllegalStateException("Restored KV stage is not active: " + stage);
        }
        IncrementalKvFiles.validateOwner(stage.request(), stage.stage(), saved);
        history.committed = meta;
    }

    private void beginSingle(SingleRequestDecode.Identity id, String request, String prefix, byte[] bytes, String meta) throws Exception {
        var stage = new SingleRequestDecode(id, meta, bytes);
        single = stage;
        JsonNode pending = completedResult(id);
        if (pending != null) {
            stage.finished.complete(new SingleRequestDecode.Boundary(id, -1, prefix, null, null, pending));
            LOG.info("qwen_resume_completed stage={}", id.stage());
            mail.execute(() -> consumeSingle(stage), "process restored Qwen stage");
            return;
        }
        ArrayNode selected = (ArrayNode) EmbeddedJob.JSON.readTree(prefix);
        var engine = new SingleRequestDecode.Engine() {
            public boolean canStart() { return canAdmit(request, prefix); }
            public String start() throws Exception {
                return startNative(request, prefix, bytes, meta);
            }
            public JsonNode step() throws Exception {
                drainProgressTerminals();
                String raw = (String) session.call("step", 1);
                return EmbeddedJob.JSON.readTree(raw).required(id.key());
            }
            public SingleRequestDecode.Boundary freeze(SingleRequestDecode.Identity identity, long checkpoint, String ids) throws Exception {
                return freezeNative(identity, checkpoint, ids);
            }
        };
        LOG.info("qwen_stage_submit stage={} prefix={}", id.stage(), selected.size());
        worker.execute(() -> stage.run(engine, selected, () ->
                mail.execute(() -> consumeSingle(stage), "complete Qwen stage")));
    }

    private JsonNode completedResult(SingleRequestDecode.Identity id) throws Exception {
        if (restartActive(id.key())) return null;
        String pending = completedStage.value();
        if (pending == null) return null;
        JsonNode saved = EmbeddedJob.JSON.readTree(pending);
        if (!id.request().equals(saved.required("requestId").asText()) || !id.stage().equals(saved.required("stage").asText())) {
            throw new IllegalStateException("Completed stage does not match restored input");
        }
        return saved.required("result");
    }

    private void consumeSingle(SingleRequestDecode stage) throws Exception {
        if (single != stage) return;
        var result = stage.finished.get();
        single = null;
        histories.remove(new StageId(stage.id));
        var selected = (ArrayNode) EmbeddedJob.JSON.readTree(result.tokens());
        LOG.info("qwen_stage_complete stage={} tokens={}", stage.id.stage(), selected.size());
        finish(stage.id.key(), selected, result.result());
        fillRestored();
    }

    // Runs exclusively on the native-session owner thread.
    private SingleRequestDecode.Boundary freezeNative(SingleRequestDecode.Identity id, long checkpoint, String confirmed) throws Exception {
        if (asyncFiles != null) return freezeAsync(checkpoint, List.of(new Member(id, confirmed))).get(0);
        String descriptor = null;
        byte[] data = null;
        if (incrementalKv) {
            IncrementalHistory lineage = histories.get(new StageId(id));
            if (lineage == null) throw new IllegalStateException("Missing incremental KV stage " + id);
            descriptor = IncrementalKvFiles.freeze(session, id, checkpoint, confirmed, lineage.committed, kvDirectory);
            // Include the barrier that captured this descriptor. A queued, not-yet-validated
            // descriptor carried over from restore must never become a new parent here.
            if (descriptor != null) {
                ObjectNode snapshot = (ObjectNode) EmbeddedJob.JSON.readTree(descriptor);
                descriptor = snapshot.put("rangeCheckpoint", checkpoint).toString();
            }
        } else if (saveKv && !kvDirectory.isEmpty()) {
            var local = java.nio.file.Files.createTempFile("qwen-export-", ".kv");
            try {
                long start = System.nanoTime();
                String sha = (String) session.call("export_file", id.key(), confirmed, local.toString());
                long exported = System.nanoTime();
                ObjectNode meta = (ObjectNode) EmbeddedJob.JSON.readTree((String) session.call("metadata", id.key(), sha));
                var blob = new org.apache.flink.core.fs.Path(kvDirectory + "/" + java.util.UUID.randomUUID() + ".kv");
                try (var dest = blob.getFileSystem().create(blob, org.apache.flink.core.fs.FileSystem.WriteMode.NO_OVERWRITE)) {
                    java.nio.file.Files.copy(local, dest);
                }
                meta.put("blob", blob.toString());
                descriptor = meta.toString();
                LOG.info("agent_kv_export checkpoint={} bytes={} covered={} blob={} native_export_ms={} upload_ms={}",
                        checkpoint, java.nio.file.Files.size(local), meta.get("kvCoveredOutputTokens"), blob,
                        TimeUnit.NANOSECONDS.toMillis(exported-start), TimeUnit.NANOSECONDS.toMillis(System.nanoTime()-exported));
            } finally { java.nio.file.Files.deleteIfExists(local); }
        } else if (saveKv) {
            data = (byte[]) session.call("export", id.key(), confirmed);
            descriptor = (String) session.call("metadata", id.key(), EmbeddedJob.hash(data));
        }
        return new SingleRequestDecode.Boundary(id, checkpoint, confirmed, descriptor, data, null);
    }

    private boolean canAdmit(String request, String prefix) {
        return (!mixedInputs && asyncFiles == null) || Boolean.TRUE.equals(session.call("can_admit_async", request, prefix));
    }

    // A batch uses one native call while the scheduler is between decode steps.
    private List<SingleRequestDecode.Boundary> freezeAsync(long checkpoint, List<Member> members) throws Exception {
        AsyncCut cut = asyncCuts.get(checkpoint);
        if (cut == null) throw new IllegalStateException("Expired asynchronous freeze " + checkpoint);
        var spec = EmbeddedJob.JSON.createArrayNode();
        var parents = new LinkedHashMap<String,String>();
        for (Member member : members) {
            var id = member.id();
            var row = spec.addObject().put("key", id.key()).put("request", id.request()).put("stage", id.stage());
            row.set("tokens", EmbeddedJob.JSON.readTree(member.tokens()));
            if (incrementalKv) {
                var lineage = histories.get(new StageId(id));
                if (lineage == null) throw new IllegalStateException("Missing incremental KV stage " + id);
                String parent = lineage.asyncParent(checkpoint, (parentCheckpoint, descriptor) -> {
                    if (!cut.ticket.pinPendingParent(id.stage(), descriptor)) return false;
                    LOG.info("qwen_async_pending_parent_selected checkpoint={} parent={} request={} stage={}",
                            checkpoint, parentCheckpoint, id.request(), id.stage());
                    return true;
                });
                row.put("incrementalKv", true).put("maxParts", maxKvParts);
                if (parent != null) {
                    row.set("parent", EmbeddedJob.JSON.readTree(parent));
                    parents.put(id.key(), parent);
                }
            }
        }
        String raw = (String) session.call("freeze_async", checkpoint, cut.ticket.localDirectory().toString(), spec.toString());
        cut.frozen = true;
        JsonNode bindings = EmbeddedJob.JSON.readTree(raw);
        if (!bindings.isObject() || bindings.size() != members.size())
            throw new IllegalStateException("Asynchronous freeze returned an unexpected set of stages");
        var boundaries = new ArrayList<SingleRequestDecode.Boundary>(members.size());
        for (Member member : members) {
            var id = member.id();
            String metadata = bindings.required(id.key()).toString();
            String descriptor = incrementalKv
                    ? cut.ticket.incrementalReference(id.request(), id.stage(), member.tokens(), metadata, parents.get(id.key()))
                    : cut.ticket.reference(id.request(), id.stage(), member.tokens(), metadata);
            boundaries.add(new SingleRequestDecode.Boundary(id, checkpoint, member.tokens(), descriptor, null, null));
        }
        return boundaries;
    }

    private void persistProgress(SingleRequestDecode.Boundary snapshot) throws Exception {
        tokens.update(snapshot.tokens());
        if (snapshot.metadata() == null) kvMeta.clear(); else kvMeta.update(snapshot.metadata());
        if (snapshot.kv() == null) kv.clear(); else kv.update(snapshot.kv());
        if (snapshot.metadata() != null && "[]".equals(snapshot.tokens())) {
            JsonNode binding = EmbeddedJob.JSON.readTree(snapshot.metadata());
            if ("prefill".equals(binding.path("phase").asText())) {
                LOG.info("qwen_prefill_checkpoint checkpoint={} stage={} selectedOutputTokens=0 kvEnd={} promptLength={}",
                        snapshot.checkpoint(), snapshot.identity().stage(),
                        binding.required("kvEnd").intValue(), binding.required("promptLength").intValue());
            }
        }
    }

    void schedule() {
        if (batch != null && !batchStarted && !active.isEmpty()) {
            batchStarted = true;
            worker.execute(batch::run);
        }
    }

    private void consumeBatch(SingleRequestDecode.Boundary result) throws Exception {
        var id = result.identity();
        var stage = active.get(id.key());
        if (stage == null || !id.equals(stage.id)) throw new IllegalStateException("Stale Qwen completion " + id);
        active.remove(id.key());
        histories.remove(new StageId(id));
        var selected = (ArrayNode) EmbeddedJob.JSON.readTree(result.tokens());
        LOG.info("qwen_stage_complete stage={} tokens={}", id.stage(), selected.size());
        selectDecodeKey(id.key());
        finish(id.key(), selected, result.result());
        fillRestored();
    }

    void finish(String id, ArrayNode selected, JsonNode delta) throws Exception {
        selectDecodeKey(id);
        ObjectNode result = (ObjectNode) EmbeddedJob.JSON.readTree(input.value());
        result.put("qwenPid", delta.path("inferencePid").asLong(ProcessHandle.current().pid()));
        result.put("generatedTokens", selected.size());
        if (delta.has("error")) result.put("status","failed").set("reason",delta.get("error"));
        else {
            result.put("status","ok").set("description",delta.required("description"));
            result.putArray("evidenceImageIds").add(result.required("imageId").asText());
        }
        emit(result);
        input.clear();
        clearDecodeState();
    }

    void clearDecodeState() throws Exception {
        completedStage.clear();
        tokens.clear();
        kv.clear();
        kvMeta.clear();
    }

    private void emit(ObjectNode result) throws Exception {
        output.collect(new StreamRecord<>(result.toString()));
        published.update(true);
    }

    void drain() throws Exception {
        fillRestored();
        while (decoding()) mail.yield();
    }

    @Override public void processElement(StreamRecord<String> record) throws Exception {
        String id = (String) getCurrentKey();
        if (input.value() != null || Boolean.TRUE.equals(published.value())) return;
        ObjectNode request = (ObjectNode) EmbeddedJob.JSON.readTree(record.getValue());
        if (request.has("reason")) {
            emit(request);
            return;
        }
        // Own the accepted record in managed state before ever yielding to a barrier.
        input.update(record.getValue());
        if (!requestRecovery) tokens.update("[]");
        fillRestored();
        while (activeCount() >= capacity) mail.yield();
        begin(id);
        schedule();
    }

    @Override public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
        super.prepareSnapshotPreBarrier(checkpointId);
        if (single != null ? restartActive(single.id.key())
                : active.isEmpty() ? requestRecovery : active.keySet().stream().allMatch(this::restartActive)) {
            LOG.info("qwen_request_checkpoint checkpoint={} active={}", checkpointId, activeCount());
            if (independentProgress) {
                for (String key : single==null ? active.keySet() : java.util.Set.of(single.id.key())) {
                    selectDecodeKey(key);
                    LOG.info("qwen_independent_checkpoint_input checkpoint={} request={} input={} tokens={} kv={} kv_meta={}",
                            checkpointId,key,input.value()!=null,tokens.value()!=null,kv.value()!=null,kvMeta.value()!=null);
                }
            }
            return;
        }
        if (asyncFiles == null || !decoding()) {
            snapshotBoundaries(checkpointId);
            return;
        }
        AsyncCut cut;
        try {
            cut = new AsyncCut(asyncFiles.reserve(checkpointId));
        } catch (java.io.IOException reservationFailure) {
            asyncFiles.failReservation(checkpointId, reservationFailure);
            return;
        }
        asyncCuts.put(checkpointId, cut);
        try {
            snapshotBoundaries(checkpointId);
            if (cut.frozen) asyncFiles.submit(cut.ticket);
            else asyncFiles.releaseEmpty(cut.ticket);
        } catch (Exception failure) {
            asyncFiles.fail(cut.ticket, failure);
        } finally {
            asyncCuts.remove(checkpointId, cut);
        }
    }

    private void snapshotBoundaries(long checkpointId) throws Exception {
        if (single != null) {
            var stage = single;
            var pause = stage.requestPause(checkpointId);
            LOG.info("qwen_checkpoint_requested stage={} checkpoint={}", stage.id.stage(), checkpointId);
            try {
                var snapshot = stage.await(pause, pauseTimeoutMs);
                if (!stage.id.equals(snapshot.identity()) ||
                        (snapshot.result() == null && snapshot.checkpoint() != checkpointId)) {
                    throw new IllegalStateException("Mismatched Qwen checkpoint boundary");
                }
                selectDecodeKey(stage.id.key());
                persistProgress(snapshot);
                recordCandidate(checkpointId, snapshot);
                if (snapshot.result() != null) {
                    persistCompleted(snapshot);
                    LOG.info("qwen_checkpoint_completed_stage checkpoint={} stage={}", checkpointId, stage.id.stage());
                }
            } finally {
                stage.release(pause);
            }
        } else if (batch != null && !active.isEmpty()) {
            var slots = active.values().stream().filter(s -> !restartActive(s.id.key())).toList();
            LOG.info("qwen_batch_checkpoint_requested checkpoint={} stages={}", checkpointId, slots.size());
            var boundaries = batch.snapshot(slots, checkpointId, pauseTimeoutMs);
            for (int i = 0; i < slots.size(); ++i) {
                var saved = boundaries.get(i);
                var id = slots.get(i).id;
                if (!id.equals(saved.identity()) || (saved.result() == null && saved.checkpoint() != checkpointId)) {
                    throw new IllegalStateException("Mismatched Qwen batch checkpoint boundary");
                }
                selectDecodeKey(id.key());
                persistProgress(saved);
                recordCandidate(checkpointId, saved);
                if (saved.result() != null) persistCompleted(saved);
                LOG.info("qwen_batch_checkpoint_slot checkpoint={} stage={} selected={} covered={} completed={}",
                        checkpointId, id.stage(), EmbeddedJob.JSON.readTree(saved.tokens()).size(),
                        saved.metadata()==null ? null : EmbeddedJob.JSON.readTree(saved.metadata()).get("kvCoveredOutputTokens"),
                        saved.result()!=null);
            }
        }
    }

    @Override public OperatorSnapshotFutures snapshotState(long checkpointId, long timestamp,
            CheckpointOptions options, CheckpointStreamFactory storage) throws Exception {
        try {
            OperatorSnapshotFutures result = super.snapshotState(checkpointId, timestamp, options, storage);
            if (asyncFiles != null) asyncFiles.bind(checkpointId, result);
            return result;
        } catch (Exception failure) {
            if (asyncFiles != null) asyncFiles.abort(checkpointId);
            throw failure;
        }
    }

    private void persistCompleted(SingleRequestDecode.Boundary snapshot) throws Exception {
        var id = snapshot.identity();
        ObjectNode pending = EmbeddedJob.JSON.createObjectNode().put("requestId", id.request()).put("stage", id.stage());
        pending.set("result", snapshot.result());
        completedStage.update(pending.toString());
    }

    private void recordCandidate(long checkpoint, SingleRequestDecode.Boundary saved) throws Exception {
        if (!incrementalKv || saved.result() != null) return;
        StageId stage = new StageId(saved.identity());
        IncrementalHistory lineage = histories.get(stage);
        if (lineage == null) throw new IllegalStateException("Missing KV lineage for " + stage);
        if (saved.metadata() == null) {
            // An evicted sequence without a usable parent can still checkpoint
            // its confirmed tokens. Invalidate the parent only on global completion.
            lineage.candidate(checkpoint, null);
            return;
        }
        // A job upgraded from full KV may have a restored full object before its
        // first new token. Only range manifests are suitable incremental parents.
        JsonNode descriptor = EmbeddedJob.JSON.readTree(saved.metadata());
        if (asyncFiles != null) {
            AsyncCut cut = asyncCuts.get(checkpoint);
            if (descriptor.path("asyncKvVersion").asInt() != 2 || descriptor.path("checkpoint").asLong(-1) != checkpoint
                    || cut == null || !cut.ticket.manifestUri().equals(descriptor.path("asyncKvManifest").asText()))
                return;
        } else if (!descriptor.has("parts") || descriptor.path("rangeCheckpoint").asLong(-1) != checkpoint) return;
        IncrementalKvFiles.validateOwner(stage.request(), stage.stage(), descriptor);
        // Only full standalone baselines can be used before Flink confirms them.
        // The file store also checks independence of the entire multi-slot ticket.
        boolean asyncBaseline = asyncFiles != null && "baseline".equals(descriptor.path("kind").textValue())
                && descriptor.path("start").asInt(-1) == 0 && descriptor.path("partCount").asInt(-1) == 1;
        lineage.candidate(checkpoint, saved.metadata(), asyncBaseline);
    }

    @Override public void notifyCheckpointComplete(long checkpointId) throws Exception {
        super.notifyCheckpointComplete(checkpointId);
        if (asyncFiles != null) asyncFiles.complete(checkpointId);
        for (var entry : histories.entrySet()) {
            IncrementalHistory history = entry.getValue();
            if (history.complete(checkpointId)) {
                if (history.committed != null) {
                    if (asyncFiles != null) {
                        JsonNode ref = EmbeddedJob.JSON.readTree(history.committed);
                        LOG.info("qwen_async_delta_parent checkpoint={} request={} stage={} kind={} end={}", checkpointId,
                                entry.getKey().request(), entry.getKey().stage(), ref.path("kind").asText(), ref.path("end").asInt());
                    } else LOG.info("qwen_kv_committed checkpoint={} stage={}", checkpointId, entry.getKey().stage());
                } else {
                    LOG.info("qwen_kv_parent_cleared checkpoint={} stage={}", checkpointId, entry.getKey());
                }
            }
        }
    }

    @Override public void notifyCheckpointAborted(long checkpointId) throws Exception {
        super.notifyCheckpointAborted(checkpointId);
        if (asyncFiles != null) {
            LOG.info("qwen_async_checkpoint_aborted checkpoint={}", checkpointId);
            asyncFiles.abort(checkpointId);
        }
        for (var history : histories.values()) history.abort(checkpointId);
    }

    @Override public void endInput() throws Exception { drain(); }

    @Override public void close() throws Exception {
        boolean nativeClosed = session == null;
        try {
            if (asyncFiles != null) asyncFiles.beginClose();
            if (worker != null) {
                if (idleMaintenance != null) idleMaintenance.cancel(false);
                if (single != null) single.stop();
                if (batch != null) batch.stop();
                try {
                    if (session != null) {
                        var closed = worker.submit(() -> {
                            try { drainProgressTerminals(); }
                            finally { session.close(); }
                        });
                        if (asyncFiles == null) closed.get(1, TimeUnit.MINUTES);
                        else closed.get();
                        nativeClosed = true;
                    }
                } finally {
                    // Let the owning thread release native resources if a blocked native call returns later.
                    worker.shutdown();
                }
            }
        } finally {
            // An interrupted close must not remove files while a native writer can still use them.
            try { if (asyncFiles != null && nativeClosed) asyncFiles.close(); }
            finally { super.close(); }
        }
    }
}
