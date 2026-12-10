package org.example.marine.embedded;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.flink.core.fs.FileSystem;
import org.apache.flink.streaming.api.operators.OperatorSnapshotFutures;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Owns only this execution attempt's private uploads and its native writer hand-off directories. */
final class AsyncKvCheckpointFiles implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(AsyncKvCheckpointFiles.class);
    private static final int MANIFEST_LIMIT = 8 * 1024 * 1024;
    static final int MAX_PARTS = 256;
    private final AsyncKvCheckpointLease lease;
    private final KvUploadVerifier verifier;
    private final long timeoutMs;
    private final long pendingTimeoutMs;
    private final ConcurrentHashMap<Long,Ticket> tickets = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Long,Exception> failedReservations = new ConcurrentHashMap<>();
    private final ExecutorService io = Executors.newFixedThreadPool(2, run -> {
        var thread = new Thread(run, "qwen-checkpoint-upload");
        thread.setDaemon(true);
        return thread;
    });
    private final Set<Path> abandonedStaging = ConcurrentHashMap.newKeySet();
    private final ScheduledExecutorService retire = Executors.newSingleThreadScheduledExecutor(r -> {
        var thread = new Thread(r,"qwen-checkpoint-staging-cleanup");
        thread.setDaemon(true);
        return thread;
    });
    private volatile boolean closing;

    AsyncKvCheckpointFiles(String remoteRoot, Path stagingRoot, String job, String operator,
                           int subtask, String attempt, long timeoutMs) throws IOException {
        this(remoteRoot,stagingRoot,job,operator,subtask,attempt,timeoutMs,false);
    }

    AsyncKvCheckpointFiles(String remoteRoot, Path stagingRoot, String job, String operator,
                           int subtask, String attempt, long timeoutMs, boolean incremental) throws IOException {
        this(remoteRoot,stagingRoot,job,operator,subtask,attempt,timeoutMs,incremental,KvUploadVerifier.readback());
    }

    AsyncKvCheckpointFiles(String remoteRoot, Path stagingRoot, String job, String operator,
                           int subtask, String attempt, long timeoutMs, boolean incremental,
                           KvUploadVerifier verifier) throws IOException {
        this(remoteRoot,stagingRoot,job,operator,subtask,attempt,timeoutMs,incremental,verifier,timeoutMs);
    }

    AsyncKvCheckpointFiles(String remoteRoot, Path stagingRoot, String job, String operator,
                           int subtask, String attempt, long timeoutMs, boolean incremental,
                           KvUploadVerifier verifier, long pendingTimeoutMs) throws IOException {
        if (timeoutMs <= 0 || pendingTimeoutMs <= 0 || subtask < 0) throw new IllegalArgumentException("Invalid snapshot settings");
        String scope = (incremental ? "async-incremental-v2/" : "async-v1/")
                + component(job) + "/" + component(operator) + "/" + subtask + "/" + component(attempt);
        lease = new AsyncKvCheckpointLease(stagingRoot.resolve(scope), new org.apache.flink.core.fs.Path(address(remoteRoot), scope));
        this.timeoutMs = timeoutMs;
        this.pendingTimeoutMs = pendingTimeoutMs;
        this.verifier = verifier;
        retire.scheduleWithFixedDelay(this::reapTerminalStages,1,1,TimeUnit.SECONDS);
    }

    private static String component(String part) {
        if (!part.matches("[a-zA-Z0-9_-][a-zA-Z0-9._-]{0,199}")) throw new IllegalArgumentException("Invalid execution scope " + part);
        return part;
    }

    static org.apache.flink.core.fs.Path address(String address) {
        try {
            var uri = java.net.URI.create(address);
            if (uri.getScheme() != null && !uri.isOpaque()) return new org.apache.flink.core.fs.Path(uri);
        } catch (IllegalArgumentException localPath) { /* Flink also accepts unescaped local paths. */ }
        return new org.apache.flink.core.fs.Path(address);
    }

    final class Ticket {
        private final long id;
        private final Path local;
        private final org.apache.flink.core.fs.Path remote;
        private final ObjectNode refs = EmbeddedJob.JSON.createObjectNode();
        private final ObjectNode parents = EmbeddedJob.JSON.createObjectNode();
        private final Map<String,Ticket> offered = new HashMap<>();
        private final Map<String,Ticket> dependencies = new HashMap<>();
        private final CompletableFuture<Void> globallyComplete = new CompletableFuture<>();
        private final CompletableFuture<Void> parentPermission = new CompletableFuture<>();
        private int version = 1;
        private final CompletableFuture<Void> uploaded = new CompletableFuture<>();
        private boolean submitted, bound, aborted;
        private Ticket(long id, UUID unique) throws IOException {
            this.id = id;
            String leaf = "cp-" + id + "-" + unique;
            local = Files.createDirectory(lease.local.resolve(leaf));
            remote = new org.apache.flink.core.fs.Path(lease.remote, leaf);
        }
        Path localDirectory() { return local; }
        String manifestUri() { return new org.apache.flink.core.fs.Path(remote, "manifest.json").toUri().toString(); }

        /** Native may still rebaseline. An offer becomes an actual dependency only for delta/reuse. */
        synchronized boolean pinPendingParent(String stage, String candidate) throws IOException {
            checkLive();
            if (submitted || refs.has(stage) || offered.containsKey(stage)) throw new IOException("Duplicate pending-parent offer");
            if (candidate == null) return false;
            JsonNode ref = EmbeddedJob.JSON.readTree(candidate);
            long parentId = ref.path("checkpoint").asLong(-1);
            if (parentId < 0 || parentId >= id) return false;
            Ticket parent = tickets.get(parentId);
            if (parent == null) return false;
            synchronized (parent) {
                if (tickets.get(parentId)!=parent || !parent.submitted || parent.aborted || parent.uploaded.isCompletedExceptionally()
                        || !parent.dependencies.isEmpty() || parent.globallyComplete.isDone()
                        || !ref.equals(parent.refs.path(stage)) || ref.path("asyncKvVersion").asInt()!=2
                        || !"baseline".equals(ref.path("kind").asText()) || ref.path("partCount").asInt()!=1) return false;
                offered.put(stage, parent);
                return true;
            }
        }
        synchronized String reference(String requestId, String stageId, String tokenJson, String nativeMetadata) throws IOException {
            return reference(requestId, stageId, tokenJson, nativeMetadata, null);
        }
        synchronized String reference(String requestId, String stageId, String tokenJson, String nativeMetadata, String request) throws IOException {
            if (aborted || submitted) throw new IOException("Snapshot no longer accepting frozen stages");
            JsonNode nativeValue = EmbeddedJob.JSON.readTree(nativeMetadata);
            if (!(nativeValue instanceof ObjectNode metadata) || !stageId.equals(metadata.path("stageId").textValue())
                    || !metadata.hasNonNull("format") || !metadata.hasNonNull("prefix")
                    || !metadata.path("kvCoveredOutputTokens").canConvertToInt() || refs.has(stageId)) {
                throw new IOException("Invalid or duplicate frozen KV binding " + stageId);
            }
            JsonNode tokens = EmbeddedJob.JSON.readTree(tokenJson);
            if (!tokens.isArray() || selectedCount(metadata) != tokens.size()) {
                throw new IOException("Invalid complete-step KV coverage " + stageId);
            }
            ObjectNode ref = metadata.deepCopy();
            ref.remove(List.of("sha256", "blob", "parts"));
            ref.put("asyncKvManifest", manifestUri()).put("asyncKvVersion", 1).put("checkpoint", id)
               .put("requestId", requestId).put("selectedTokenSha256", hashJson(tokens));
            if (request != null) ref.put("inputSha256", sha(request.getBytes(StandardCharsets.UTF_8)));
            refs.set(stageId, ref);
            return ref.toString();
        }
        synchronized String incrementalReference(String requestId, String stageId, String tokenJson,
                String nativeMetadata, String committedParentRef) throws IOException {
            reference(requestId, stageId, tokenJson, nativeMetadata);
            ObjectNode ref = (ObjectNode) refs.get(stageId);
            if (!requestId.equals(EmbeddedJob.JSON.readTree(nativeMetadata).path("requestId").textValue())) {
                throw new IOException("Mismatched native request identity");
            }
            validateRange(ref);
            ref.put("asyncKvVersion", 2).put("partCount", 1);
            Ticket pending = offered.remove(stageId);
            if (!ref.path("kind").asText().equals("baseline")) {
                JsonNode parent = committedParentRef == null ? null : EmbeddedJob.JSON.readTree(committedParentRef);
                if (parent == null || parent.path("asyncKvVersion").asInt() != 2
                        || !parent.path("checkpoint").isIntegralNumber() || parent.get("checkpoint").longValue() < 0
                        || !parent.path("end").equals(ref.get("start"))) throw new IOException("Invalid committed KV parent");
                var ancestor = address(parent.path("asyncKvManifest").asText());
                if (ancestor.getParent() == null || !ancestor.getName().equals("manifest.json")
                        || (remote.getParent().equals(ancestor.getParent().getParent()) && parent.get("checkpoint").longValue() >= id)) {
                    throw new IOException("Invalid checkpoint ordering within an execution attempt");
                }
                for (String field : List.of("requestId","stageId","format","inputSha256","modelSha256","promptLength",
                        "photoSha256","inputPixelSha256","processorSha256")) {
                    if (!ref.path(field).equals(parent.path(field))) throw new IOException("Mismatched committed KV parent " + field);
                }
                if (parent.has("visualRanges") && !parent.get("visualRanges").equals(ref.path("visualRanges"))) {
                    throw new IOException("Mismatched committed KV parent visual ranges");
                }
                // A prompt-only parent has no selected output; a decode parent includes
                // the known token just past its KV end.
                validateRange(parent);
                long count = selectedCount(parent);
                JsonNode selected = EmbeddedJob.JSON.readTree(tokenJson);
                if (count > selected.size()) throw new IOException("Invalid parent token prefix length");
                ArrayNode prefix = EmbeddedJob.JSON.createArrayNode();
                for (int i = 0; i < count; ++i) prefix.add(selected.get(i));
                if (!hashJson(prefix).equals(parent.path("selectedTokenSha256").asText())) throw new IOException("Diverged KV parent");
                int previous = nonnegative(parent.path("partCount"));
                int countParts = previous + ("delta".equals(ref.get("kind").asText()) ? 1 : 0);
                if (previous < 1 || previous > MAX_PARTS || countParts > MAX_PARTS) throw new IOException("KV chain limit exceeded");
                ref.put("partCount", countParts);
                parents.set(stageId, parent);
                if (pending != null) {
                    if (!parent.equals(pending.refs.path(stageId))) throw new IOException("Changed pending parent binding");
                    dependencies.put(stageId,pending);
                    LOG.info("qwen_pending_parent_bound checkpoint={} stage={} parent_checkpoint={}",id,stageId,pending.id);
                }
            }
            version = 2;
            // Keep the same JSON numeric representation as the descriptor passed to the
            // engine and stored in Flink (a small checkpoint ID round-trips as an IntNode).
            String encoded=ref.toString();
            refs.set(stageId,EmbeddedJob.JSON.readTree(encoded));
            return encoded;
        }
        synchronized void checkLive() throws IOException {
            if (aborted || Thread.currentThread().isInterrupted()) throw new IOException("Cancelled KV checkpoint " + id);
        }
        synchronized void cancel() {
            if (aborted) return;
            aborted = true;
            uploaded.completeExceptionally(new CancellationException("Aborted KV checkpoint " + id));
            globallyComplete.completeExceptionally(new CancellationException("Unusable parent checkpoint " + id));
            parentPermission.completeExceptionally(new CancellationException("Aborted dependent checkpoint " + id));
            try {
                if (Files.exists(local)) Files.writeString(local.resolve("cancelled"), "cancel", StandardOpenOption.CREATE);
            } catch (IOException e) { LOG.warn("Could not mark cancelled native snapshot {}", local, e); }
        }
    }

    Ticket reserve(long checkpoint) throws IOException {
        return reserve(checkpoint, UUID.randomUUID());
    }

    synchronized Ticket reserve(long checkpoint, UUID unique) throws IOException {
        if (closing || checkpoint < 0 || tickets.containsKey(checkpoint)) throw new IOException("Invalid checkpoint reservation " + checkpoint);
        Ticket ticket = new Ticket(checkpoint, unique);
        tickets.put(checkpoint, ticket);
        return ticket;
    }

    void releaseEmpty(Ticket ticket) throws IOException {
        synchronized (ticket) {
            if (ticket.submitted || !ticket.refs.isEmpty()) throw new IOException("Snapshot is not an unused reservation");
            tickets.remove(ticket.id, ticket);
            Files.deleteIfExists(ticket.local.resolve("cancelled"));
            Files.deleteIfExists(ticket.local);
        }
    }

    synchronized void submit(Ticket ticket) throws IOException {
        synchronized (ticket) {
            ticket.checkLive();
            if (closing || tickets.get(ticket.id) != ticket || ticket.submitted) throw new IOException("Invalid checkpoint submission");
            ticket.submitted = true;
        }
        Set<Ticket> required = new HashSet<>(ticket.dependencies.values());
        if (!required.isEmpty()) {
            // Completing/cancelling this private gate detaches the large child state
            // immediately. Older parents retain at most this small, already terminal signal.
            var gate = ticket.parentPermission;
            var remaining = new AtomicInteger(required.size());
            for (Ticket parent : required) {
                parent.globallyComplete.whenComplete((unused,error) -> {
                    if (error != null) gate.completeExceptionally(error);
                    else if (remaining.decrementAndGet() == 0) gate.complete(null);
                });
            }
            gate.orTimeout(pendingTimeoutMs,TimeUnit.MILLISECONDS).whenComplete((unused,error) -> {
                if (error != null) {
                    LOG.warn("qwen_pending_child_declined checkpoint={} reason={}",ticket.id,error.toString());
                    ticket.cancel();
                }
            });
        }
        io.execute(() -> publish(ticket));
    }

    void bind(long checkpoint, OperatorSnapshotFutures futures) {
        Exception failure = failedReservations.remove(checkpoint);
        if (failure != null) {
            futures.setKeyedStateManagedFuture(new AsyncKvCheckpointFuture<>(futures.getKeyedStateManagedFuture(),
                    CompletableFuture.failedFuture(failure), () -> abort(checkpoint)));
            return;
        }
        Ticket ticket = tickets.get(checkpoint);
        if (ticket == null) return;
        synchronized (ticket) {
            if (!ticket.submitted || ticket.bound) throw new IllegalStateException("Missing or duplicate asynchronous checkpoint " + checkpoint);
            ticket.bound = true;
            futures.setKeyedStateManagedFuture(new AsyncKvCheckpointFuture<>(futures.getKeyedStateManagedFuture(),
                    ticket.uploaded, () -> abort(checkpoint)));
        }
        ticket.uploaded.whenComplete((unused, error) -> {
            if (error != null || ticket.version != 2) tickets.remove(checkpoint,ticket);
        });
    }

    /** An exact callback is the sole proof of global success. A later ID never confirms a missed parent. */
    synchronized void complete(long checkpoint) {
        for (Ticket ticket : tickets.values()) {
            if (ticket.id > checkpoint || !tickets.remove(ticket.id,ticket)) continue;
            if (ticket.id == checkpoint && ticket.uploaded.isDone() && !ticket.uploaded.isCompletedExceptionally()) {
                ticket.globallyComplete.complete(null);
                LOG.info("qwen_pending_parent_outcome checkpoint={} decision=complete", ticket.id);
            } else {
                ticket.cancel();
                LOG.info("qwen_pending_parent_outcome checkpoint={} decision=subsumed", ticket.id);
            }
        }
    }

    void abort(long checkpoint) {
        failedReservations.remove(checkpoint);
        Ticket ticket = tickets.remove(checkpoint);
        if (ticket != null) {
            synchronized (ticket) {
                ticket.cancel();
                if (!ticket.submitted) abandonedStaging.add(ticket.local);
            }
            LOG.info("qwen_pending_parent_outcome checkpoint={} decision=aborted", checkpoint);
        }
    }

    void fail(Ticket ticket, Exception error) {
        synchronized (ticket) {
            ticket.submitted = true;
            ticket.uploaded.completeExceptionally(error);
            ticket.cancel();
            abandonedStaging.add(ticket.local);
        }
    }

    void failReservation(long checkpoint, IOException error) {
        failedReservations.put(checkpoint, error);
        LOG.warn("Could not reserve KV staging for checkpoint {}", checkpoint, error);
    }

    /** Called before native shutdown; this method never waits for a mailbox or the inference thread. */
    synchronized void beginClose() {
        if (closing) return;
        closing = true;
        for (Ticket ticket : tickets.values()) ticket.cancel();
        io.shutdown();
    }

    @Override public void close() throws Exception {
        beginClose();
        if (!io.awaitTermination(timeoutMs,TimeUnit.MILLISECONDS)) {
            io.shutdownNow();
            if (!io.awaitTermination(timeoutMs,TimeUnit.MILLISECONDS)) throw new IOException("Snapshot uploaders are still active");
        }
        retire.shutdown();
        if (!retire.awaitTermination(timeoutMs,TimeUnit.MILLISECONDS)) throw new IOException("Staging cleanup still active");
        // Native session shutdown must have joined its writers before the operator calls close().
        lease.close();
        tickets.clear();
        failedReservations.clear();
    }

    private void reapTerminalStages() {
        for (Path dir : abandonedStaging) {
            if (!Files.isRegularFile(dir.resolve("ready.json")) && !Files.isRegularFile(dir.resolve("error.json"))) continue;
            try {
                AsyncKvCheckpointLease.removeStage(dir);
                abandonedStaging.remove(dir);
            } catch (IOException e) { LOG.warn("Could not retire abandoned KV staging directory {}",dir,e); }
        }
    }

    private void publish(Ticket ticket) {
        boolean nativeFinished = false;
        var fsPath = ticket.remote;
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        try {
            Path ready = ticket.local.resolve("ready.json"), error = ticket.local.resolve("error.json");
            while (!(nativeFinished = Files.isRegularFile(ready) || Files.isRegularFile(error))) {
                ticket.checkLive();
                if (System.nanoTime() >= deadline) throw new IOException("Native KV writer did not finish checkpoint " + ticket.id);
                Thread.sleep(10);
            }
            if (Files.exists(error)) throw new IOException("Native KV snapshot failed: " + readLocalJson(error).path("error").asText());
            ticket.checkLive();
            JsonNode notice = readLocalJson(ready);
            if (notice.path("checkpoint").asLong(-1) != ticket.id || !notice.path("objects").isArray()) throw new IOException("Wrong checkpoint in native ready file");
            ObjectNode entries = EmbeddedJob.JSON.createObjectNode();
            Set<String> filenames = new HashSet<>();
            FileSystem fs = fsPath.getFileSystem();
            if (fs.exists(fsPath)) throw new IOException("KV checkpoint destination already exists");
            fs.mkdirs(fsPath);
            for (JsonNode object : notice.get("objects")) {
                String stage = object.required("stageId").asText();
                JsonNode ref = ticket.refs.get(stage);
                if (ref == null || entries.has(stage) || ref.path("asyncKvVersion").asInt() != ticket.version) throw new IOException("Invalid native snapshot stage/version");
                ObjectNode row = entries.putObject(stage);
                row.set("binding", ref);
                ArrayNode parts = null;
                JsonNode nativeMeta = object.path("metadata");
                if (ref.has("phase")) {
                    for (String field : List.of("phase","promptLength","kvEnd","prefix","kvCoveredOutputTokens",
                            "requestId","stageId","format","inputSha256","modelSha256","photoSha256",
                            "inputPixelSha256","processorSha256","visualRanges")) {
                        if (!ref.path(field).equals(nativeMeta.path(field))) throw new IOException("Different frozen native " + field);
                    }
                }
                if (ticket.version == 2) {
                    for (String field : List.of("format","stageId","requestId","prefix","kvCoveredOutputTokens","promptLength",
                                                "start","end","kind","inputSha256","modelSha256")) {
                        if (!ref.required(field).equals(nativeMeta.path(field))) throw new IOException("Different frozen native " + field);
                    }
                    // Build only the private part here. Its pending parent's manifest
                    // may not exist yet; the join takes place after global confirmation.
                    parts = EmbeddedJob.JSON.createArrayNode();
                    row.set("parts", parts);
                    if ("reuse".equals(ref.path("kind").asText())) {
                        if (object.path("bytes").asLong(-1) != 0 || object.hasNonNull("file") || object.hasNonNull("sha256")) {
                            throw new IOException("Unexpected data for reused checkpoint");
                        }
                        logRange(ticket.id, ref, 0, ref.path("partCount").intValue());
                        continue;
                    }
                }
                String name = object.required("file").asText();
                if (!name.matches("[A-Za-z0-9_-]+\\.kv") || !filenames.add(name)) throw new IOException("Invalid native snapshot file");
                Path file = ticket.local.resolve(name);
                long bytes = object.path("bytes").asLong(-1);
                String digest = object.path("sha256").asText();
                if (!Files.isRegularFile(file,LinkOption.NOFOLLOW_LINKS) || bytes <= 0 || Files.size(file) != bytes || !digest.matches("[0-9a-f]{64}")) {
                    throw new IOException("Invalid native snapshot size or checksum for " + stage);
                }
                if (!nativeMeta.isMissingNode()) {
                    for (String field : List.of("format","stageId","prefix","kvCoveredOutputTokens")) {
                        if (!ref.required(field).equals(nativeMeta.required(field))) throw new IOException("Different frozen native identity " + field);
                    }
                }
                var blob = blobPath(fsPath, stage);
                long start = System.nanoTime();
                var transfer = verifier.write(file,blob,fs,bytes,digest,ticket::checkLive);
                try { ticket.checkLive(); }
                catch (IOException late) {
                    LOG.info("qwen_pending_late_transfer_ignored checkpoint={} stage={}",ticket.id,stage);
                    throw late;
                }
                LOG.info("qwen_kv_transfer checkpoint={} stage={} mode={} route={} put_bytes={} body_put_ms={} head_ms={} readback_bytes={} readback_ms={}",
                        ticket.id, stage, transfer.mode(), transfer.route(), transfer.writtenBytes(),
                        TimeUnit.NANOSECONDS.toMillis(transfer.putNanos()),TimeUnit.NANOSECONDS.toMillis(transfer.headNanos()),
                        transfer.readbackBytes(),TimeUnit.NANOSECONDS.toMillis(transfer.readbackNanos()));
                ObjectNode descriptor = parts == null ? row : parts.addObject();
                descriptor.put("blob",blob.toUri().toString()).put("sha256",digest).put("bytes",bytes);
                if (parts != null) {
                    descriptor.put("start",ref.get("start").intValue()).put("end",ref.get("end").intValue());
                    logRange(ticket.id,ref,bytes,ref.path("partCount").intValue());
                }
                LOG.info("qwen_async_kv_uploaded checkpoint={} stage={} bytes={} upload_verify_ms={} blob={}",
                        ticket.id, stage, bytes, TimeUnit.NANOSECONDS.toMillis(System.nanoTime()-start), blob);
                Ticket pending=ticket.dependencies.get(stage);
                if (pending!=null) LOG.info("qwen_pending_kv_uploaded checkpoint={} stage={} parent_checkpoint={} bytes={}",
                        ticket.id,stage,pending.id,bytes);
            }
            if (entries.size() != ticket.refs.size()) throw new IOException("Missing stage in native snapshot");
            if (ticket.dependencies.isEmpty()) {
                publishManifest(ticket,entries);
            } else {
                // Waiting never occupies either the task thread or an upload worker.
                // Upload progress and exact global confirmation may arrive in either order.
                ticket.parentPermission.thenRunAsync(() -> {
                    try {
                        ticket.checkLive();
                        publishManifest(ticket,entries);
                    } catch (Throwable failure) { publicationFailed(ticket,failure); }
                },io).whenComplete((unused,dispatchError) -> {
                    if (dispatchError != null) publicationFailed(ticket,dispatchError);
                });
            }
        } catch (Throwable failure) {
            publicationFailed(ticket,failure);
        } finally {
            if (nativeFinished) {
                try { AsyncKvCheckpointLease.removeStage(ticket.local); }
                catch (IOException e) { LOG.warn("Could not retire native KV staging directory {}",ticket.local,e); }
            } else abandonedStaging.add(ticket.local);
        }
    }

    private void publicationFailed(Ticket ticket, Throwable failure) {
        if (ticket.uploaded.completeExceptionally(failure)) {
            LOG.warn("Asynchronous KV checkpoint {} failed",ticket.id,failure);
        }
        ticket.cancel();
        // An ambiguous write never establishes ownership. Leave its prefix to fenced GC.
    }

    private void publishManifest(Ticket ticket, ObjectNode entries) throws IOException {
            ticket.checkLive();
            if (ticket.version==2) {
                var it=entries.fields();
                while (it.hasNext()) {
                    var field=it.next();
                    JsonNode parent=ticket.parents.get(field.getKey());
                    ObjectNode row=(ObjectNode)field.getValue();
                    if (parent!=null) {
                        ArrayNode chain=readParts(parent);
                        chain.addAll((ArrayNode)row.get("parts"));
                        row.set("parts",chain);
                    }
                    validateParts(row.get("binding"),row);
                }
            }
            var fsPath=ticket.remote;
            FileSystem fs=fsPath.getFileSystem();
            ObjectNode manifest = EmbeddedJob.JSON.createObjectNode().put("version",ticket.version).put("checkpoint",ticket.id);
            manifest.set("entries",entries);
            manifest.put("entriesSha256", hashJson(entries));
            byte[] encoded = EmbeddedJob.JSON.writeValueAsBytes(manifest);
            if (encoded.length > MANIFEST_LIMIT) throw new IOException("KV manifest too large");
            ticket.checkLive();
            // Persist a conservative intent *before* publication. An attempt crash after this marker
            // makes the directory ineligible for orphan GC even if the manifest later disappears.
            try (var intent = fs.create(new org.apache.flink.core.fs.Path(fsPath,"publishing"),FileSystem.WriteMode.NO_OVERWRITE)) {
                intent.write(1);
            }
            long manifestStart = System.nanoTime();
            try (var out = fs.create(address(ticket.manifestUri()),FileSystem.WriteMode.NO_OVERWRITE)) { out.write(encoded); }
            long manifestWritten = System.nanoTime();
            try (var in = fs.open(address(ticket.manifestUri()))) {
                checkCopy(in,null,encoded.length,sha(encoded),ticket::checkLive);
            }
            LOG.info("qwen_kv_manifest_verified checkpoint={} put_bytes={} put_ms={} readback_bytes={} readback_ms={}",
                    ticket.id,encoded.length,TimeUnit.NANOSECONDS.toMillis(manifestWritten-manifestStart),encoded.length,
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime()-manifestWritten));
            synchronized (ticket) {
                ticket.checkLive();
                if (!ticket.dependencies.isEmpty()) LOG.info("qwen_pending_child_publish checkpoint={}",ticket.id);
                LOG.info("qwen_async_kv_published checkpoint={} stages={} manifest={}",ticket.id,entries.size(),ticket.manifestUri());
                ticket.uploaded.complete(null);
            }
    }

    private static org.apache.flink.core.fs.Path blobPath(org.apache.flink.core.fs.Path root, String stage) {
        return new org.apache.flink.core.fs.Path(root,sha(stage.getBytes(StandardCharsets.UTF_8))+".kv");
    }
    private static void logRange(long checkpoint, JsonNode ref, long bytes, int parts) {
        LOG.info("qwen_async_kv_range checkpoint={} stage={} kind={} start={} end={} written_bytes={} parts={}",
                checkpoint,ref.path("stageId").asText(),ref.path("kind").asText(),ref.get("start"),ref.get("end"),bytes,parts);
    }

    private static int nonnegative(JsonNode value) throws Unusable {
        if (!value.isIntegralNumber() || !value.canConvertToInt() || value.intValue() < 0) throw new Unusable("Invalid KV position");
        return value.intValue();
    }

    /** Infer the output count for legacy decode snapshots; validate the explicit phase for new ones. */
    private static long selectedCount(JsonNode ref) throws Unusable {
        int covered = nonnegative(ref.path("kvCoveredOutputTokens"));
        if (!ref.has("phase") && !ref.has("kvEnd")) return (long)covered + 1;
        int prompt = nonnegative(ref.path("promptLength"));
        int end = nonnegative(ref.path("kvEnd"));
        String phase = ref.path("phase").asText();
        if ("prefill".equals(phase) && covered == 0 && end > 0 && end < prompt) return 0;
        if ("decode".equals(phase) && prompt > 0 && end == (long)prompt + covered) return (long)covered + 1;
        throw new Unusable("Invalid KV phase or token boundary");
    }

    private static void validateRange(JsonNode ref) throws Unusable {
        int start = nonnegative(ref.path("start")), end = nonnegative(ref.path("end"));
        int prompt = nonnegative(ref.path("promptLength")), covered = nonnegative(ref.path("kvCoveredOutputTokens"));
        String kind = ref.path("kind").asText();
        selectedCount(ref);
        long expectedEnd = ref.has("kvEnd") ? ref.get("kvEnd").longValue() : (long)prompt + covered;
        if (prompt == 0 || expectedEnd != end || start > end
                || !(start == 0 ? "baseline" : start == end ? "reuse" : "delta").equals(kind)
                || !ref.path("modelSha256").asText().matches("[0-9a-f]{64}")
                || !ref.path("inputSha256").asText().matches("[0-9a-f]{64}")) throw new Unusable("Invalid frozen KV interval/identity");
    }

    private static JsonNode loadManifest(org.apache.flink.core.fs.Path manifest) throws IOException {
        var fs = manifest.getFileSystem();
        if (!fs.exists(manifest)) throw new Unusable("Missing manifest " + manifest);
        JsonNode index;
        try (var in = fs.open(manifest)) {
            byte[] bytes = in.readNBytes(MANIFEST_LIMIT+1);
            if (bytes.length > MANIFEST_LIMIT) throw new Unusable("Oversize KV manifest");
            index = EmbeddedJob.JSON.readTree(bytes);
        } catch (JsonProcessingException | java.io.FileNotFoundException e) { throw new Unusable("Unreadable KV manifest: " + e.getMessage()); }
        if (index == null || !index.path("version").isIntegralNumber()
                || !Set.of(1,2).contains(index.path("version").asInt()) || !index.path("checkpoint").isIntegralNumber()
                || !index.path("entries").isObject() || index.path("entries").isEmpty()
                || !hashJson(index.get("entries")).equals(index.path("entriesSha256").asText())) throw new Unusable("Incorrect KV manifest");
        return index;
    }

    private static JsonNode readEntry(JsonNode ref) throws IOException {
        JsonNode index = loadManifest(address(ref.path("asyncKvManifest").asText()));
        JsonNode entry = index.path("entries").path(ref.path("stageId").asText());
        if (index.path("version").asInt() != ref.path("asyncKvVersion").asInt()
                || !index.get("checkpoint").equals(ref.get("checkpoint")) || !ref.equals(entry.get("binding"))) {
            throw new Unusable("KV manifest binding differs from managed state");
        }
        return entry;
    }

    private static ArrayNode readParts(JsonNode ref) throws IOException {
        return validateParts(ref, readEntry(ref));
    }

    private static boolean validPayload(JsonNode descriptor) {
        return descriptor.path("bytes").isIntegralNumber() && descriptor.path("bytes").canConvertToLong()
                && descriptor.path("bytes").asLong() > 0 && descriptor.path("sha256").asText().matches("[0-9a-f]{64}");
    }

    private static ArrayNode validateParts(JsonNode ref, JsonNode entry) throws IOException {
        validateRange(ref);
        if (!(entry.path("parts") instanceof ArrayNode parts) || parts.isEmpty()
                || parts.size() > MAX_PARTS || parts.size() != nonnegative(ref.path("partCount"))) throw new Unusable("Invalid KV part count");
        int cursor = 0, lastStart = -1;
        var seen = new HashSet<String>();
        for (JsonNode part : parts) {
            int start = nonnegative(part.path("start")), end = nonnegative(part.path("end"));
            String uri = part.path("blob").asText();
            org.apache.flink.core.fs.Path path;
            try { path = address(uri); }
            catch (IllegalArgumentException e) { throw new Unusable("Invalid KV blob address"); }
            if (path.getParent() == null || !path.getParent().getName().matches(AsyncKvCheckpointLease.CUT)
                    || !blobPath(path.getParent(),ref.path("stageId").asText()).toUri().toString().equals(uri)
                    || !validPayload(part) || !seen.add(uri) || start != cursor || end <= start) throw new Unusable("Invalid KV part sequence");
            lastStart = start;
            cursor = end;
        }
        if (cursor != ref.get("end").asInt()) throw new Unusable("Incomplete KV chain");
        if (!"reuse".equals(ref.get("kind").asText())) {
            var expected = blobPath(address(ref.get("asyncKvManifest").asText()).getParent(),ref.get("stageId").asText());
            if (lastStart != ref.get("start").intValue() || !expected.toUri().toString().equals(parts.get(parts.size()-1).path("blob").asText())) {
                throw new Unusable("Last KV part does not belong to this checkpoint/range");
            }
        }
        return parts;
    }

    /** The retention catalogue points to manifests; their flattened object lists may span attempts. */
    static Set<String> retainedCuts(org.apache.flink.core.fs.Path manifest) throws IOException {
        JsonNode index = loadManifest(manifest);
        Set<String> cuts = new HashSet<>();
        cuts.add(manifest.getParent().getName());
        var fields = index.path("entries").fields();
        while (fields.hasNext()) {
            var field = fields.next();
            JsonNode row = field.getValue(), binding = row.path("binding");
            if (!field.getKey().equals(binding.path("stageId").asText())
                    || !manifest.toUri().equals(address(binding.path("asyncKvManifest").asText()).toUri())
                    || index.path("version").asInt() != binding.path("asyncKvVersion").asInt()
                    || !index.get("checkpoint").equals(binding.get("checkpoint"))) throw new Unusable("Invalid retained binding");
            if (index.get("version").asInt() == 2) {
                for (JsonNode part : validateParts(binding,row)) cuts.add(address(part.get("blob").asText()).getParent().getName());
            }
        }
        return cuts;
    }
    static void checkCopy(InputStream in, OutputStream out, long count, String hash, S3ChecksumClient.Check cancelled) throws IOException {
        MessageDigest digest = shaInstance();
        byte[] block = new byte[1024*1024];
        long total = 0;
        int n;
        while ((n = in.read(block)) != -1) {
            cancelled.run();
            total += n;
            if (total > count) throw new CorruptBytes("KV object longer than its declared length");
            digest.update(block,0,n);
            if (out != null) out.write(block,0,n);
        }
        if (total != count || !hash.equals(HexFormat.of().formatHex(digest.digest()))) throw new CorruptBytes("KV size or SHA-256 mismatch");
    }
    private static JsonNode readLocalJson(Path local) throws IOException {
        if (Files.size(local) > MANIFEST_LIMIT) throw new IOException("Oversize native KV manifest");
        return EmbeddedJob.JSON.readTree(Files.readAllBytes(local));
    }
    private static String hashJson(JsonNode node) throws IOException { return sha(EmbeddedJob.JSON.writeValueAsBytes(node)); }
    private static MessageDigest shaInstance() {
        try { return MessageDigest.getInstance("SHA-256"); }
        catch (NoSuchAlgorithmException impossible) { throw new IllegalStateException(impossible); }
    }
    private static String sha(byte[] payload) { return HexFormat.of().formatHex(shaInstance().digest(payload)); }

    static String restore(NativeSession session, String request, String tokens, JsonNode ref) throws Exception {
        return restore((path,meta) -> (String) session.call("start",request,tokens,path,meta),request,tokens,ref);
    }

    @FunctionalInterface interface Resume { String start(String path,String metadata) throws Exception; }

    static String restore(Resume engine, String request, String tokens, JsonNode ref) throws Exception {
        JsonNode input = EmbeddedJob.JSON.readTree(request);
        String id = input.required("requestId").asText();
        String stage = input.path("phaseRequestId").asText(input.path("decodeKey").asText(id));
        JsonNode selected = EmbeddedJob.JSON.readTree(tokens);
        if (!Set.of(1,2).contains(ref.path("asyncKvVersion").asInt()) || !id.equals(ref.path("requestId").asText())
                || !selected.isArray() || selected.size() != selectedCount(ref)
                || !stage.equals(ref.path("stageId").asText()) || !hashJson(selected).equals(ref.path("selectedTokenSha256").asText())
                || (ref.has("inputSha256") && !ref.get("inputSha256").asText().equals(sha(request.getBytes(StandardCharsets.UTF_8))))) {
            throw new IllegalStateException("Async KV state does not belong to restored input or tokens");
        }
        boolean multi = ref.path("asyncKvVersion").asInt() == 2;
        var paths = new ArrayList<Path>();
        try {
            ObjectNode meta = ((ObjectNode)ref).deepCopy();
            try {
                JsonNode entry = readEntry(ref);
                ArrayNode parts;
                if (multi) {
                    parts = validateParts(ref,entry);
                    meta.set("parts",parts);
                } else {
                    var expected = blobPath(address(ref.get("asyncKvManifest").asText()).getParent(), stage);
                    if (!validPayload(entry) || !expected.toUri().toString().equals(entry.path("blob").asText())) throw new Unusable("Invalid full KV object");
                    meta.put("sha256",entry.get("sha256").asText());
                    parts = EmbeddedJob.JSON.createArrayNode().add(entry);
                }
                for (JsonNode part : parts) {
                    long downloadStarted = System.nanoTime();
                    var blob = address(part.get("blob").asText());
                    var fs = blob.getFileSystem();
                    long bytes = part.get("bytes").longValue();
                    if (!fs.exists(blob) || fs.getFileStatus(blob).getLen() != bytes) throw new Unusable("Missing or truncated KV object");
                    Path file = Files.createTempFile("qwen-import-",".kv");
                    paths.add(file);
                    try (var in = fs.open(blob); var out = Files.newOutputStream(file)) {
                        checkCopy(in,out,bytes,part.get("sha256").asText(),()->{});
                    }
                    LOG.info("qwen_async_kv_download checkpoint={} stage={} bytes={} blob={} download_verify_ns={}",
                            ref.get("checkpoint"),stage,bytes,blob,System.nanoTime()-downloadStarted);
                }
            } catch (Unusable | CorruptBytes | java.io.FileNotFoundException e) {
                LOG.warn("qwen_async_kv_fallback stage={} reason={}",stage,e.getMessage());
                return engine.start(null,ref.toString());
            }
            String argument = multi ? EmbeddedJob.JSON.writeValueAsString(paths.stream().map(Path::toString).toList()) : paths.get(0).toString();
            return engine.start(argument,meta.toString());
        } finally {
            for (Path file : paths) Files.deleteIfExists(file);
        }
    }
    private static final class Unusable extends IOException { Unusable(String message) { super(message); } }
    private static final class CorruptBytes extends IOException { CorruptBytes(String message) { super(message); } }
}
