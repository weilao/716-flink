package org.example.marine.embedded;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.operators.SlotSharingGroup;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.reader.TextLineInputFormat;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.example.marine.MarineFusionFunction;

public final class FusedReplayJob {
    static String request(String raw, String version, JsonNode photos) throws Exception {
        JsonNode snapshot = EmbeddedJob.JSON.readTree(raw);
        var r = EmbeddedJob.JSON.createObjectNode();
        r.put("snapshotId", snapshot.required("snapshot_id").textValue());
        r.put("imageId", snapshot.at("/inputs/optical/event_id").textValue());
        r.put("generationVersion", version);
        var summary = r.putObject("summary");
        summary.set("navigation", snapshot.at("/situation/ownship/position_wgs84"));
        summary.set("surfaceClasses", snapshot.at("/situation/surface/class_counts"));
        summary.set("sonarClasses", snapshot.at("/situation/underwater/class_counts"));
        summary.set("timeBasis", snapshot.required("time_basis"));
        r.set("snapshot", snapshot);
        if (photos != null) {
            var photo = photos.required(r.required("imageId").asText());
            if (!photo.required("sampleId").equals(snapshot.at("/inputs/optical/sample_id"))
                    || !photo.required("eventId").equals(r.required("imageId"))) {
                throw new IllegalStateException("Snapshot and original photograph differ");
            }
            r.set("photo", photo);
        }
        r.put("requestId", EmbeddedJob.hash(EmbeddedJob.sorted(r).toString().getBytes(StandardCharsets.UTF_8)));
        return r.toString();
    }

    static String generationVersion(JsonNode c, boolean agent) throws Exception {
        boolean nativePhotos=c.path("vllmPhotoInput").asBoolean(false);
        return (agent ? "fused-agent-v2/" : "fused-observation-v1/") + EmbeddedJob.backendVersion(c) + c.required("modelSha256").asText() + "/"
                + c.required("samplingMode").asText() + "/" + c.required("context") + "/" + c.required("maxTokens")
                + (c.has("mmproj") || nativePhotos ? "/photo-v1/" + (nativePhotos ? "hf" : c.required("mmprojSha256").asText())
                        + "/" + c.required("photoMaxEdge").asInt() : "");
    }

    public static void main(String[] args) throws Exception {
        String config = Files.readString(Path.of(args[0]));
        String fusion = Files.readString(Path.of(args[1]));
        JsonNode c = EmbeddedJob.JSON.readTree(config);
        boolean agent = "assessment-advice".equals(c.path("reportMode").asText());
        boolean nativePhotos = c.path("vllmPhotoInput").asBoolean(false);
        JsonNode photos = c.has("mmproj") || nativePhotos
                ? EmbeddedJob.JSON.readTree(Files.readString(Path.of(c.required("photoIndex").asText()))) : null;
        String version = generationVersion(c,agent);
        var settings = new Configuration();
        settings.set(CheckpointingOptions.ENABLE_UNALIGNED, false);
        settings.set(CheckpointingOptions.MAX_CONCURRENT_CHECKPOINTS, 2);
        settings.setString("execution.checkpointing.dir", c.required("checkpoints").asText());
        var env = StreamExecutionEnvironment.getExecutionEnvironment(settings);
        env.setRuntimeMode(RuntimeExecutionMode.STREAMING);
        env.setParallelism(1);
        env.enableCheckpointing(c.required("checkpointMs").longValue());
        for (String role : new String[]{"detector", "decoder"}) {
            env.registerSlotSharingGroup(SlotSharingGroup.newBuilder(role).setCpuCores(0.5)
                    .setTaskHeapMemoryMB(64).setExternalResource(role, 1).build());
        }
        var source = FileSource.forRecordStreamFormat(new TextLineInputFormat(),
                new org.apache.flink.core.fs.Path(c.required("input").asText())).build();
        var ordered = env.fromSource(source, WatermarkStrategy.noWatermarks(), "Ordered replay")
                .uid("fused-replay-source-v1").slotSharingGroup("detector");
        ObjectNode detectionConfig = c.deepCopy();
        JsonNode sonarResize = EmbeddedJob.JSON.readTree(fusion).get("sonar_resize_short_max_side");
        if (sonarResize != null) {
            detectionConfig.set("sonar_resize_short_max_side", sonarResize);
        }
        var observations = ordered.map(new EmbeddedJob.Detect("fusion-detect", detectionConfig.toString()))
                .name("YOLO11n and FCOS-Polar").uid("fused-replay-detect-v1").slotSharingGroup("detector");
        var requests = observations.keyBy(raw -> EmbeddedJob.JSON.readTree(raw).required("fusion_key").asText(), Types.STRING)
                .process(new MarineFusionFunction(fusion, c.required("auditDirectory").asText()))
                .name("Navigation and image alignment").uid("fused-replay-align-v1").slotSharingGroup("detector")
                .map(raw -> request(raw, version, photos)).returns(Types.STRING).slotSharingGroup("detector");
        if (agent) {
            requests.keyBy(AgentReportOperator::streamKey, Types.STRING)
                    .transform("Qwen assessment and advice", Types.STRING, new AgentReportOperator.Factory(config,version))
                    .uid("fused-agent-v1").setMaxParallelism(128).slotSharingGroup("decoder")
                    .sinkTo(new org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink<>())
                    .name("Committed agent OutputEvents").uid("fused-agent-output-v1").slotSharingGroup("decoder");
        } else {
            var results = requests.keyBy(raw -> EmbeddedJob.JSON.readTree(raw).required("requestId").asText(), Types.STRING)
                    .transform("Qwen incremental decode", Types.STRING, new QwenOperator.Factory(config, version))
                    .uid("fused-replay-qwen-v1").setMaxParallelism(128).slotSharingGroup("decoder");
            results.sinkTo(new ReportDatabaseSink(c.required("resultEndpoint").asText(), 10000, 3))
                    .name("Persist complete reports").uid("fused-replay-sink-v1").slotSharingGroup("decoder");
        }
        env.execute("716 navigation, optical and sonar replay");
    }
}
