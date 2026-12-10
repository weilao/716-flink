package org.example.marine.embedded;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.flink.core.fs.FileSystem;
import org.apache.flink.core.fs.Path;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

final class IncrementalKvFiles {
    private static final Logger LOG = LoggerFactory.getLogger(IncrementalKvFiles.class);

    static final class UnusableObject extends IOException {
        UnusableObject(String message, Exception cause) { super(message, cause); }
    }

    static long download(Path object, java.nio.file.Path local) throws IOException {
        var fs = object.getFileSystem();
        try (var in = fs.open(object)) {
            return Files.copy(in, local, StandardCopyOption.REPLACE_EXISTING);
        } catch (FileNotFoundException | NoSuchFileException e) {
            // FileNotFoundException can also indicate an unreadable file. Only a
            // confirmed absent source allows recovery from the token state.
            if (fs.exists(object)) throw e;
            throw new UnusableObject("Missing checkpoint KV object " + object, e);
        }
    }

    static String freeze(NativeSession session, SingleRequestDecode.Identity id, long checkpoint,
                         String tokens, String committed, String directory) throws Exception {
        return freeze(id, checkpoint, committed, directory, temp ->
                (String) session.call("export_interval", id.key(), tokens, temp.toString(), committed));
    }

    @FunctionalInterface
    interface RangeExporter { String write(java.nio.file.Path temp) throws Exception; }

    static void validateOwner(String request, String stage, JsonNode metadata) {
        boolean scoped = metadata.path("syncKvVersion").asInt() >= 2 || metadata.path("asyncKvVersion").asInt() >= 2;
        if (!stage.equals(metadata.path("stageId").textValue())
                || ((scoped || metadata.has("requestId")) && !request.equals(metadata.path("requestId").textValue())))
            throw new IllegalStateException("KV belongs to a different request or stage: " + request + "/" + stage);
    }

    static String freeze(SingleRequestDecode.Identity id, long checkpoint, String committed,
                         String directory, RangeExporter exporter) throws Exception {
        JsonNode parent = committed == null ? null : EmbeddedJob.JSON.readTree(committed);
        if (parent != null) validateOwner(id.request(), id.stage(), parent);
        var temp = Files.createTempFile("qwen-range-", ".kv");
        try {
            long started = System.nanoTime();
            String raw = exporter.write(temp);
            long exported = System.nanoTime();
            ObjectNode next = (ObjectNode) EmbeddedJob.JSON.readTree(raw);
            if (next.path("tokenOnly").asBoolean(false)) {
                LOG.info("qwen_kv_token_only checkpoint={} stage={}", checkpoint, id.stage());
                return null;
            }
            if (next.path("reused").asBoolean(false)) {
                if (parent == null) throw new IllegalStateException("Cannot reuse an absent KV snapshot");
                LOG.info("qwen_kv_reused checkpoint={} stage={} end={}", checkpoint, id.stage(), parent.required("end"));
                return committed;
            }
            // Legacy llama.cpp may omit the stage on its native response. The Java
            // manifest has always recorded it. The current vLLM ABI supplies both IDs.
            if (!next.has("stageId") && !next.has("syncKvVersion")) next.put("stageId", id.stage());
            validateOwner(id.request(), id.stage(), next);
            int start = next.required("start").intValue();
            int end = next.required("end").intValue();
            if (start < 0 || end <= start || (start != 0 && (parent == null || parent.required("end").intValue() != start))) {
                throw new IllegalStateException("Unexpected native KV range");
            }
            if (start > 0 && (!parent.path("parts").isArray() || parent.path("parts").isEmpty()))
                throw new IllegalStateException("Missing committed KV baseline");
            ArrayNode parts = start == 0 ? EmbeddedJob.JSON.createArrayNode() : (ArrayNode) parent.required("parts").deepCopy();
            Path object = new Path(new Path(directory), UUID.randomUUID() + ".kv");
            long size = Files.size(temp);
            try (var out = object.getFileSystem().create(object, FileSystem.WriteMode.NO_OVERWRITE)) {
                Files.copy(temp, out);
            }
            parts.addObject().put("start", start).put("end", end).put("sha256", next.required("sha256").asText())
                    .put("bytes", size).put("blob", object.toString()).put("checkpoint", checkpoint);
            next.put("requestId", id.request()).put("writtenAtCheckpoint", checkpoint).set("parts", parts);
            LOG.info("qwen_kv_checkpoint checkpoint={} stage={} range=[{},{}) bytes={} blob={} parts={} native_export_ms={} upload_ms={} parent_checkpoint={}",
                    checkpoint, id.stage(), start, end, size, object, parts.size(),
                    TimeUnit.NANOSECONDS.toMillis(exported-started), TimeUnit.NANOSECONDS.toMillis(System.nanoTime()-exported),
                    start > 0 ? parent.path("writtenAtCheckpoint").asLong(-1) : -1);
            return next.toString();
        } finally {
            Files.deleteIfExists(temp);
        }
    }

    static String restore(NativeSession session, String request, String prefix, JsonNode saved, String meta) throws Exception {
        var temps = new ArrayList<java.nio.file.Path>();
        var names = EmbeddedJob.JSON.createArrayNode();
        try {
            for (JsonNode part : saved.required("parts")) {
                Path object = new Path(part.required("blob").textValue());
                var temp = Files.createTempFile("qwen-import-range-", ".kv");
                temps.add(temp);
                long bytes = download(object, temp);
                if (bytes != part.required("bytes").longValue()) {
                    throw new UnusableObject("Wrong byte count for checkpoint KV object " + object, null);
                }
                LOG.info("qwen_kv_download blob={} bytes={}", object, bytes);
                names.add(temp.toString());
            }
            return (String) session.call("start", request, prefix, names.toString(), meta);
        } finally {
            for (var temp : temps) Files.deleteIfExists(temp);
        }
    }
}
