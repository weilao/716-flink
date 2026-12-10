package org.example.marine.embedded;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.serialization.SimpleStringEncoder;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.reader.TextLineInputFormat;
import org.apache.flink.connector.file.sink.FileSink;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.streaming.api.functions.sink.filesystem.rollingpolicies.OnCheckpointRollingPolicy;

public final class EmbeddedJob {
    static final ObjectMapper JSON = new ObjectMapper();
    static int batchSlots(JsonNode config) {
        JsonNode slots = config.get("batchSlots");
        if (slots == null) {
            boolean singleByDefault = "vllm".equals(config.path("inferenceBackend").asText())
                    || !config.path("mmproj").asText("").isBlank();
            return singleByDefault ? 1 : 2;
        }
        if (!slots.isIntegralNumber() || !slots.canConvertToInt() || slots.intValue() < 1) {
            throw new IllegalArgumentException("batchSlots must be a positive integer");
        }
        return slots.intValue();
    }

    static String hash(byte[] data) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(data));
    }

    static String backendVersion(JsonNode c) throws Exception {
        int slots = batchSlots(c);
        boolean requestRecovery = QwenOperator.requestRecovery(c);
        String backend = c.path("inferenceBackend").asText("llama.cpp");
        String reviewImageMode = c.path("reviewImageMode").asText("montage");
        if (!"montage".equals(reviewImageMode)
                && !("separate".equals(reviewImageMode) && c.path("vllmMixedInput").asBoolean(false))) {
            throw new IllegalArgumentException("reviewImageMode must be montage, or separate with vllmMixedInput=true");
        }
        if (c.path("vllmMixedInput").asBoolean(false)
                && (!"vllm".equals(backend) || c.path("vllmPhotoInput").asBoolean(false)
                    || c.path("photoDirectory").asText("").isBlank() || c.path("photoMaxEdge").asInt() < 28)) {
            throw new IllegalArgumentException("vllmMixedInput requires vLLM, a photo directory, photoMaxEdge >= 28 and vllmPhotoInput=false");
        }
        if ("llama.cpp".equals(backend)) {
            if (c.has("vllmModel") || c.path("vllmPhotoInput").asBoolean(false)) {
                throw new IllegalArgumentException("vllmModel and vllmPhotoInput require inferenceBackend=vllm");
            }
            return ""; // Preserve existing request IDs and recovery keys.
        }
        if (!"vllm".equals(backend) || !"embedded".equals(c.path("modelRoute").asText("embedded"))) {
            throw new IllegalArgumentException("Expected llama.cpp or embedded vllm");
        }
        if (!c.path("vllmModel").isTextual() || c.path("vllmModel").asText().isBlank()
                || !c.path("modelSha256").asText().matches("[0-9a-f]{64}") || c.has("mmproj")) {
            throw new IllegalArgumentException("vLLM requires vllmModel and a model SHA-256; use vllmPhotoInput for photos");
        }
        if (c.path("vllmPhotoInput").asBoolean(false) && (slots != 1
                || (!requestRecovery && c.path("incrementalKv").asBoolean(false)) || c.path("photoMaxEdge").asInt(0) < 28
                || c.path("photoIndex").asText().isBlank() || c.path("photoDirectory").asText().isBlank())) {
            throw new IllegalArgumentException("Photo reports require one slot, a photo index/directory, and photoMaxEdge >= 28");
        }
        ObjectNode generationOptions = JSON.createObjectNode();
        c.fields().forEachRemaining(field -> {
            String key = field.getKey();
            if ((key.startsWith("vllm") && !java.util.Set.of("vllmModel", "vllmPython", "vllmAllocatedGpuUuid", "vllmMixedInput").contains(key))
                    || java.util.Set.of("temperature", "topP", "topK", "samplingSeed", "seed",
                        "repeatPenalty", "modelName").contains(key)) {
                generationOptions.set(key, field.getValue());
            }
        });
        return "vllm-0.18.0/" + hash(sorted(generationOptions).toString().getBytes(StandardCharsets.UTF_8)) + "/";
    }

    static String normalize(String line, String version) throws Exception {
        ObjectNode r;
        try {
            r = (ObjectNode) JSON.readTree(line);
            for (String k : new String[]{"snapshotId","modality","imageId","image","imageSha256"}) {
                if (!r.path(k).isTextual() || r.get(k).asText().isBlank()) {
                    throw new IllegalArgumentException("Missing " + k);
                }
            }
            if (!r.path("summary").isObject() || !r.path("imageSha256").asText().matches("[0-9a-f]{64}")
                    || !java.util.Set.of("optical","sonar").contains(r.get("modality").asText())) {
                throw new IllegalArgumentException("Invalid modality, digest or summary");
            }
            // Only contract fields can enter the trusted result envelope.
            r.retain("snapshotId","imageId","image","imageSha256","modality","summary","revision","eventTime");
        } catch (Exception invalid) {
            r = JSON.createObjectNode().put("status","failed").put("reason",invalid.toString())
                    .put("inputSha256",hash(line.getBytes(StandardCharsets.UTF_8)));
        }
        r.put("generationVersion",version);
        // Canonicalize nested observation keys before deriving identity.
        JsonNode canonical = JSON.valueToTree(JSON.convertValue(r, Object.class));
        r.put("requestId",hash(sorted(canonical).toString().getBytes(StandardCharsets.UTF_8)));
        return r.toString();
    }

    static JsonNode sorted(JsonNode n) {
        if (n.isArray()) {
            var a = JSON.createArrayNode();
            n.forEach(v -> a.add(sorted(v)));
            return a;
        }
        if (!n.isObject()) return n;
        var result = JSON.createObjectNode();
        java.util.TreeSet<String> keys = new java.util.TreeSet<>();
        n.fieldNames().forEachRemaining(keys::add);
        keys.forEach(k -> result.set(k, sorted(n.get(k))));
        return result;
    }

    static final class Detect extends RichMapFunction<String,String> {
        final String kind, config;
        transient NativeSession session;
        Detect(String kind, String config) { this.kind = kind; this.config = config; }
        @Override public void open(OpenContext c) throws Exception { session = new NativeSession(kind, config); }
        @Override public String map(String s) { return (String) session.call("infer", s); }
        @Override public void close() { if (session != null) session.close(); }
    }

    static DataStream<String> detect(DataStream<String> input, String kind, String config, int parallelism) {
        return input.filter(s -> kind.equals(JSON.readTree(s).path("modality").asText()))
                .rebalance().map(new Detect(kind, config)).name(kind + " detection")
                .uid("embedded-detect-" + kind + "-v1").setParallelism(parallelism);
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 1) throw new IllegalArgumentException("Expected job config JSON path");
        String config = Files.readString(Path.of(args[0]));
        JsonNode c = JSON.readTree(config);
        for (String k : new String[]{"context","maxTokens","segmentTokens","opticalParallelism","sonarParallelism","qwenParallelism"}) {
            if (!c.path(k).canConvertToInt() || c.get(k).asInt() <= 0) throw new IllegalArgumentException(k);
        }
        String mode = c.has("samplingMode") ? c.get("samplingMode").asText() : "greedy";
        if (!mode.equals("greedy") && !mode.equals("probability")) {
            throw new IllegalArgumentException("samplingMode must be greedy or probability");
        }
        String version = "chatml-observation-v1/" + backendVersion(c) + mode + "/" + c.required("modelSha256").asText()
                + "/" + c.get("context") + "/" + c.get("maxTokens");
        var settings = new org.apache.flink.configuration.Configuration();
        settings.setString("execution.checkpointing.dir",c.required("checkpoints").asText());
        int attempts = c.path("restartAttempts").asInt(3);
        if (attempts < 0) throw new IllegalArgumentException("restartAttempts must be nonnegative");
        settings.setString("restart-strategy.type", attempts == 0 ? "none" : "fixed-delay");
        if (attempts > 0) {
            settings.setString("restart-strategy.fixed-delay.attempts", Integer.toString(attempts));
            settings.setString("restart-strategy.fixed-delay.delay", "5 s");
        }
        var env = StreamExecutionEnvironment.getExecutionEnvironment(settings);
        env.setRuntimeMode(RuntimeExecutionMode.STREAMING);
        env.enableCheckpointing(c.path("checkpointMs").asLong(10000));
        var builder = FileSource.forRecordStreamFormat(new TextLineInputFormat(),
                new org.apache.flink.core.fs.Path(c.required("input").asText()));
        long discoveryMs = c.path("discoveryMs").asLong(0);
        if (discoveryMs > 0) builder.monitorContinuously(java.time.Duration.ofMillis(discoveryMs));
        var source = builder.build();
        var requests = env.fromSource(source, WatermarkStrategy.noWatermarks(), "immutable JSONL frames")
                .uid("embedded-frames-v1").map(s -> normalize(s, version)).returns(Types.STRING);
        var invalid = requests.filter(s -> JSON.readTree(s).has("reason"));
        var observations = detect(requests,"optical",config,c.get("opticalParallelism").asInt())
                .union(detect(requests,"sonar",config,c.get("sonarParallelism").asInt()), invalid);
        var results = observations.keyBy(s -> JSON.readTree(s).get("requestId").asText(), Types.STRING)
                .transform("Qwen incremental decode", Types.STRING, new QwenOperator.Factory(config,version))
                .uid("embedded-qwen-v1").setMaxParallelism(128).setParallelism(c.get("qwenParallelism").asInt());
        if (c.has("resultEndpoint")) {
            results.sinkTo(new ReportDatabaseSink(c.required("resultEndpoint").asText(),
                    c.path("deliveryTimeoutMs").asInt(5000), c.path("deliveryAttempts").asInt(3)))
                    .name("Idempotent report database").uid("embedded-result-database-v1");
        } else {
            results.sinkTo(FileSink.forRowFormat(new org.apache.flink.core.fs.Path(c.required("output").asText()),
                    new SimpleStringEncoder<String>("UTF-8")).withRollingPolicy(OnCheckpointRollingPolicy.build()).build())
                    .uid("embedded-results-v1");
        }
        env.execute("716 embedded observation inference");
    }
}
