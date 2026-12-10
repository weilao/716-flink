package org.example.marine.embedded;

import java.nio.file.*;
import java.nio.charset.StandardCharsets;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.operators.SlotSharingGroup;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;

/** Isolated placement for the existing production journal source, decoder and reply publisher. */
public final class GpuWarmTrial {
    public static void main(String[] args) throws Exception {
        var c=EmbeddedJob.JSON.readTree(Files.readAllBytes(Path.of(args[0])));
        var broker=new WorkJournal.Config(c.required("bootstrapServers").asText(),c.required("workTopic").asText(),
                c.required("scenarioId").asText(),c.required("runId").asText(),"sink.fast.v1");
        var conf=new Configuration();
        conf.setString("execution.checkpointing.dir", c.required("checkpoints").asText());
        var env=StreamExecutionEnvironment.getExecutionEnvironment(conf);
        env.setParallelism(1);
        env.enableCheckpointing(3000);
        String role="warmtrial";
        env.registerSlotSharingGroup(SlotSharingGroup.newBuilder(role).setCpuCores(.5)
                .setTaskHeapMemoryMB(64).setExternalResource(role,1).build());
        String version=EmbeddedJob.hash(("desktop-visual/1|"+c.required("modelSha256").asText()).getBytes(StandardCharsets.UTF_8));
        env.fromSource(new WorkJournalSource(broker,false),WatermarkStrategy.noWatermarks(),"Visual calls",Types.STRING)
                .slotSharingGroup(role).keyBy(s->WorkJournal.id(EmbeddedJob.JSON.readTree(s)),Types.STRING)
                .transform("M8 visual inference",Types.STRING,new VisualJournal.Factory(c.toString(),version,broker,true))
                .uid("fs-desktop-visual-v1").setMaxParallelism(128).slotSharingGroup(role)
                .map(new VisualJournal.Publish(broker,true)).returns(Types.STRING).slotSharingGroup(role)
                .sinkTo(new DiscardingSink<>()).slotSharingGroup(role);
        env.execute("Qwen M8 warm standby "+broker.run());
    }
}
