package org.example.marine.embedded;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import org.apache.flink.agents.api.AgentsExecutionEnvironment;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.operators.SlotSharingGroup;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.*;
import org.apache.flink.streaming.api.datastream.*;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import static org.apache.flink.agents.api.configuration.AgentConfigOptions.*;

public final class FastSlowEmbeddedJob {
    /** Shared by the fusion authority and the review agent. Leave bounded replays untouched. */
    static String liveFusion(JsonNode cfg, String source) throws Exception {
        if (cfg.path("bounded").asBoolean(true) || !"live".equals(cfg.path("mediaMode").asText())) return source;
        ObjectNode fusion = (ObjectNode) EmbeddedJob.JSON.readTree(source);
        // Source boundaries are independent of the optional identity policy.
        fusion.put("liveClipBoundaries", cfg.path("liveClipBoundaries").asBoolean(false));
        if (!cfg.path("liveExtendedRelink").asBoolean(true))
            return cfg.has("liveClipBoundaries") ? fusion.toString() : source;
        if (!fusion.has("liveIdentityTracking")) fusion.put("liveIdentityTracking", true);
        if (cfg.hasNonNull("frames"))
            fusion.put("liveIdentityMediaRoot", Path.of(cfg.get("frames").asText()).resolve("live-media").toString());
        if (!fusion.has("liveVisualChecks")) fusion.put("liveVisualChecks", cfg.path("liveVisualChecks").asBoolean(true));
        if (!fusion.has("trackletCoastUs")) fusion.put("trackletCoastUs", 900_000);
        if (!fusion.has("visionHoldMaxUs")) fusion.put("visionHoldMaxUs", 4_000_000);
        if (!fusion.has("visionFreshUs")) fusion.put("visionFreshUs", 900_000);
        if (!fusion.has("admissionMinDurationUs")) fusion.put("admissionMinDurationUs", 250_000);
        if (!fusion.has("liveIdentityWaitUs")) fusion.put("liveIdentityWaitUs", 2_000_000);
        if (!fusion.has("relinkReviewLeaseUs")) fusion.put("relinkReviewLeaseUs", 8_000_000);
        if (!fusion.has("minWaterlineBottomRatio")) fusion.put("minWaterlineBottomRatio", .36);
        if (!fusion.has("liveRejectLargeCornerBoxes")) fusion.put("liveRejectLargeCornerBoxes", true);
        if (!fusion.has("liveConfirmedAlertsOnly")) fusion.put("liveConfirmedAlertsOnly", true);
        if (!fusion.has("alertRaiseConsecutiveSweeps")) fusion.put("alertRaiseConsecutiveSweeps", 2);
        if (!fusion.has("relinkHardCapUs")) fusion.put("relinkHardCapUs", 30_000_000);
        long cap = fusion.path("relinkHardCapUs").asLong();
        if (!fusion.has("relinkBaseUs")) fusion.put("relinkBaseUs", cap);
        if (!fusion.has("maxOcclusionGapUs")) fusion.put("maxOcclusionGapUs", cap);
        if (!fusion.has("historyHorizonUs")) fusion.put("historyHorizonUs", Math.max(10_000_000, cap));
        return fusion.toString();
    }

    public static void main(String[] args) throws Exception {
        if (args.length<2 || args.length>3 || (args.length==3 && !args[2].equals("--plan")))
            throw new IllegalArgumentException("FastSlowEmbeddedJob job.json fusion.json [--plan]");
        ObjectNode c=(ObjectNode)EmbeddedJob.JSON.readTree(Files.readAllBytes(Path.of(args[0])));
        c.put("batchSlots", EmbeddedJob.batchSlots(c));
        String fusion=liveFusion(c,Files.readString(Path.of(args[1])));
        JsonNode width=c.path("qwenParallelism");
        if (!width.isMissingNode() && (!width.isIntegralNumber() || !width.canConvertToInt()))
            throw new IllegalArgumentException("qwenParallelism must be an integer");
        int replicas=width.asInt(1);
        if (!"vllm".equals(c.required("inferenceBackend").asText()) || !"embedded".equals(c.required("modelRoute").asText())
                || replicas<1 || replicas>128) throw new IllegalArgumentException("Expected embedded vLLM with 1..128 subtasks");
        boolean bounded=c.path("bounded").asBoolean(true);
        if (!bounded && "live".equals(c.path("mediaMode").asText()) && c.has("opticalParallelism")) {
            JsonNode detectors=c.required("opticalParallelism");
            if (!detectors.isIntegralNumber() || !detectors.canConvertToInt()
                    || detectors.intValue()<1 || detectors.intValue()>2)
                throw new IllegalArgumentException("Live opticalParallelism must be 1 or 2");
            if (detectors.intValue()==2)
                c.put("liveCoordinator",true).put("liveAdaptiveSampling",true);
        }
        Set<String> identities=new LinkedHashSet<>(Set.of(c.required("runId").asText()));
        if (c.has("additionalReplayIds")) {
            if (!c.required("additionalReplayIds").isArray() || !"camera_radar".equals(c.path("inputProfile").asText()))
                throw new IllegalArgumentException("additionalReplayIds requires camera_radar and an array");
            for (JsonNode id:c.required("additionalReplayIds"))
                if (!id.isTextual() || !id.asText().matches("[A-Za-z0-9][A-Za-z0-9._-]{0,126}") || !identities.add(id.asText()))
                    throw new IllegalArgumentException("Invalid or duplicate replay ID");
        }
        var broker=new WorkJournal.Config(c.required("bootstrapServers").asText(), c.required("workTopic").asText(),
                c.required("scenarioId").asText(),c.required("runId").asText(),c.path("realtimeTopic").asText("sink.fast.v1"),identities);
        if ("camera_radar".equals(c.required("inputProfile").asText()) && !"sink.fast.v1".equals(broker.realtimeTopic()))
            throw new IllegalArgumentException("The desktop alert sink uses sink.fast.v1");
        String actions=c.path("actionStateTopic").asText(broker.topic()+".actions");
        Set<String> reserved=new HashSet<>(List.of("nav.image.v1","nav.radar.v1","nav.radar.event-offset.v1",
                "nav.revision.v1","sink.fast.v1","sink.slow.v1",broker.realtimeTopic(),c.path("entityTopic").asText("sink.entity.v2")));
        if (reserved.contains(broker.topic())
                || (c.path("actionStateKafka").asBoolean(true) && (actions.equals(broker.topic()) || reserved.contains(actions))))
            throw new IllegalArgumentException("Keep work and action topics separate from application inputs and outputs");
        if (!"camera_radar".equals(c.required("inputProfile").asText())) throw new IllegalArgumentException("Desktop replay requires camera_radar");
        var settings=new Configuration();
        settings.set(CheckpointingOptions.ENABLE_UNALIGNED,false);
        settings.set(CheckpointingOptions.MAX_CONCURRENT_CHECKPOINTS,c.path("maxConcurrentCheckpoints").asInt(2));
        settings.setString("execution.checkpointing.dir",c.required("checkpoints").asText());
        settings.setString("execution.checkpointing.timeout", c.path("checkpointTimeoutMs").asLong(600000)+" ms");
        var env=StreamExecutionEnvironment.getExecutionEnvironment(settings);
        if(!bounded && "live".equals(c.path("mediaMode").asText())) env.setBufferTimeout(5);
        env.setRuntimeMode(RuntimeExecutionMode.STREAMING); env.setParallelism(1);
        env.enableCheckpointing(c.required("checkpointMs").asLong());
        boolean split=!bounded && "live".equals(c.path("mediaMode").asText()) && c.path("liveAdaptiveSampling").asBoolean(false) && c.path("liveCoordinator").asBoolean(false);
        for (String role:split?List.of("detector","decoder","coordinator"):List.of("detector","decoder"))
            env.registerSlotSharingGroup(SlotSharingGroup.newBuilder(role).setCpuCores(0.5)
                    .setTaskHeapMemoryMB(64).setExternalResource(role,1).build());
        c.remove("resultEndpoint");
        c.put("desktopVisual", true).put("vllmMixedInput", true).put("vllmPhotoInput", false);
        if (c.has("visualRecoveryMode")) c.set("recoveryMode",c.required("visualRecoveryMode"));
        boolean independent="independent_kv".equals(c.path("recoveryMode").asText());
        if (independent && (replicas!=1 || !Path.of(c.required("qwenProgressDirectory").asText()).isAbsolute()))
            throw new IllegalArgumentException("independent_kv requires one decoder and an absolute qwenProgressDirectory");
        String version=EmbeddedJob.hash(("desktop-visual/1|" + c.required("modelSha256").asText())
                .getBytes(java.nio.charset.StandardCharsets.UTF_8));
        var agents=AgentsExecutionEnvironment.getExecutionEnvironment(env);
        var settingsAgent=agents.getConfig();
        String visualUrl=c.required("desktopVisualUrl").asText();

        settingsAgent.setStr(cn.ship716.nav.agent.NavigationReviewAgent.DISTRIBUTED_CONFIG,fusion);
        settingsAgent.setStr(cn.ship716.nav.agent.NavigationReviewAgent.DISTRIBUTED_VISUAL_URL,visualUrl);
        settingsAgent.setStr(cn.ship716.nav.agent.NavigationReviewAgent.DISTRIBUTED_LLM_URL,"");
        settingsAgent.setBool(cn.ship716.nav.agent.NavigationReviewAgent.DISTRIBUTED_LLM_CONFIGURED,false);
        settingsAgent.setBool(cn.ship716.nav.agent.NavigationReviewAgent.DISTRIBUTED_VLM_CONFIGURED,true);
        if(c.path("actionStateKafka").asBoolean(true)) {
            settingsAgent.set(ACTION_STATE_STORE_BACKEND,"kafka");
            settingsAgent.set(KAFKA_BOOTSTRAP_SERVERS,broker.bootstrap());
            settingsAgent.set(KAFKA_ACTION_STATE_TOPIC,actions);
            settingsAgent.set(KAFKA_ACTION_STATE_TOPIC_NUM_PARTITIONS,1);
        }
        DataStream<String> terminals=null;
        for(String run:identities) {
            ObjectNode cfg=c.deepCopy().put("runId",run).put("visualJobRunId",broker.run());
            int start=env.getTransformations().size();
            var frames=FastSlowInputs.desktop(env,cfg,fusion);
            var terminal=cn.ship716.nav.cluster.DesktopLaneHooks.review(agents,frames,cfg,fusion,visualUrl);
            for(int i=start;i<env.getTransformations().size();i++) {
                var t=env.getTransformations().get(i);
                if(t.getUid()==null) t.setUid("fs-desktop-review-"+(i-start));
                t.setUid(t.getUid()+"/"+run);
                t.setSlotSharingGroup(split && !t.getUid().startsWith("fs-live-arm-detector/") ? "coordinator" : "detector");
            }
            terminals=terminals==null?terminal:terminals.union(terminal);
        }
        if (bounded) terminals.transform("Close visual requests after desktop review and feedback",Types.STRING,new VisualJournal.End(broker))
                .uid("fs-visual-end-v1").setParallelism(1).slotSharingGroup("detector")
                .sinkTo(new DiscardingSink<>()).slotSharingGroup("detector");
        String visualIoGroup=split?"coordinator":c.path("hardwareStandby").asBoolean(false) ? "decoder" : "detector";
        env.fromSource(new WorkJournalSource(broker,bounded),WatermarkStrategy.noWatermarks(),"Desktop visual calls",Types.STRING)
                .uid("fs-visual-source-v1").setParallelism(1).slotSharingGroup(visualIoGroup)
                .keyBy(s->WorkJournal.id(EmbeddedJob.JSON.readTree(s)),Types.STRING)
                .transform("In-process vLLM desktop visual evidence",Types.STRING,new VisualJournal.Factory(c.toString(),version,broker,independent))
                .uid("fs-desktop-visual-v1").setMaxParallelism(128).setParallelism(replicas).slotSharingGroup("decoder")
                .map(new VisualJournal.Publish(broker,independent)).returns(Types.STRING).uid("fs-visual-reply-v1").slotSharingGroup(visualIoGroup)
                .sinkTo(new DiscardingSink<>()).slotSharingGroup(visualIoGroup);
        if(args.length==3){System.out.println(env.getExecutionPlan());return;}
        agents.execute("716 desktop visual review "+broker.key());
    }
}


