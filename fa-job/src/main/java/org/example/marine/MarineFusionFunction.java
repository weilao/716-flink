package org.example.marine;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

/** All fusion business state is in one explicitly versioned keyed JSON value. */
public final class MarineFusionFunction extends KeyedProcessFunction<String,String,String>
        implements CheckpointedFunction {
    private final String configJson;
    private final String auditDirectory;
    private transient JsonNode config;
    private transient ValueState<String> keyed;
    private transient boolean restored;
    // Audit copies are never read by the algorithm or used for recovery.
    private transient Map<String,JsonNode> auditCopies;
    private transient Set<String> restoredKeys;

    public MarineFusionFunction(String configJson,String auditDirectory) {
        this.configJson=configJson;this.auditDirectory=auditDirectory;
    }
    @Override public void open(OpenContext ignored) throws Exception {
        config=MarineFusionLogic.JSON.readTree(configJson);
        keyed=getRuntimeContext().getState(new ValueStateDescriptor<>("marine-fusion-state-json-v1",Types.STRING));
        auditCopies=new LinkedHashMap<>();restoredKeys=new HashSet<>();
    }
    @Override public void processElement(String raw,Context ctx,Collector<String> out) throws Exception {
        JsonNode event=MarineFusionLogic.JSON.readTree(raw);
        String stateJson=keyed.value();
        ObjectNode state=stateJson==null?MarineFusionLogic.initial(config):(ObjectNode)MarineFusionLogic.JSON.readTree(stateJson);
        if(restored && restoredKeys.add(ctx.getCurrentKey())) {
            write("restored-fusion-state/"+MarineFusionLogic.hash(ctx.getCurrentKey())+".json",
                    MarineFusionLogic.object("key",ctx.getCurrentKey(),"restored_from_keyed_state",stateJson!=null,"state",state));
        }
        ObjectNode snapshot=MarineFusionLogic.ingest(state,event,config);
        keyed.update(state.toString());
        auditCopies.put(ctx.getCurrentKey(),state.deepCopy());
        if(auditDirectory!=null) {
            write("fusion-inputs/"+MarineFusionLogic.hash(event.path("event_id").asText())+".json",event);
            write("fusion-state-latest.json",MarineFusionLogic.object("key",ctx.getCurrentKey(),"state",state));
        }
        if(snapshot==null)return;
        if(!snapshot.path("quality").path("complete").asBoolean()) {
            write("incomplete-snapshots/"+MarineFusionLogic.hash(snapshot.path("snapshot_id").asText())+".json",snapshot);
            return;
        }
        write("flink-snapshots/"+MarineFusionLogic.hash(snapshot.path("snapshot_id").asText())+".json",snapshot);
        out.collect(snapshot.toString());
    }
    private void write(String relative,JsonNode value) throws Exception {
        if(auditDirectory==null)return;
        Path target=Path.of(auditDirectory).resolve(relative);Files.createDirectories(target.getParent());
        Path temporary=target.resolveSibling(target.getFileName()+".next");
        Files.writeString(temporary,value.toString());
        Files.move(temporary,target,java.nio.file.StandardCopyOption.REPLACE_EXISTING);
    }
    @Override public void initializeState(FunctionInitializationContext ctx) { restored=ctx.isRestored(); }
    @Override public void snapshotState(FunctionSnapshotContext ctx) throws Exception {
        write("fusion-checkpoints/checkpoint-"+ctx.getCheckpointId()+".json",
                MarineFusionLogic.object("checkpoint_id",ctx.getCheckpointId(),"keys",auditCopies));
    }
}
