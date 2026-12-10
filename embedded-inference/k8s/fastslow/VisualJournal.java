package org.example.marine.embedded;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.operators.MailboxExecutor;
import org.apache.flink.streaming.api.operators.*;
import org.apache.flink.streaming.api.operators.legacy.YieldingOperatorFactory;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.LoggerFactory;

/** The durable model-call boundary between desktop evidence preparation and its original consumer. */
final class VisualJournal {
    static final class End extends AbstractStreamOperator<String> implements OneInputStreamOperator<String,String>,BoundedOneInput {
        final WorkJournal.Config broker;
        End(WorkJournal.Config broker){this.broker=broker;}
        public void processElement(StreamRecord<String> row) {}
        public void endInput() throws Exception {
            try(var writer=new WorkJournal.Writer(broker)){
                writer.append(WorkJournal.row("VISUAL_END","",EmbeddedJob.JSON.createObjectNode()));
            }
        }
    }

    static final class Factory extends AbstractStreamOperatorFactory<String> implements
            OneInputStreamOperatorFactory<String,String>,YieldingOperatorFactory<String> {
        final String cfg,version;
        final WorkJournal.Config broker;
        final boolean independent;
        Factory(String cfg,String version,WorkJournal.Config broker,boolean independent){
            this.cfg=cfg;this.version=version;this.broker=broker;this.independent=independent;
        }
        @SuppressWarnings("unchecked")
        public <T extends StreamOperator<String>> T createStreamOperator(StreamOperatorParameters<String> p){
            return (T)new Decoder(p,getMailboxExecutor(),cfg,version,broker,independent);
        }
        public Class<? extends StreamOperator> getStreamOperatorClass(ClassLoader ignored){return Decoder.class;}
    }

    static final class Decoder extends QwenOperator {
        private final WorkJournal.Config broker;
        private final boolean independent;
        private transient ResultJournal terminal;
        Decoder(StreamOperatorParameters<String> p,MailboxExecutor mailbox,String cfg,String version,
                WorkJournal.Config broker,boolean independent){
            super(p,mailbox,cfg,version);
            this.broker=broker;this.independent=independent;
        }
        @Override public void open() throws Exception {
            if (independent) terminal=new ResultJournal(broker);
            try { super.open(); }
            catch (Exception failure) {
                if (terminal!=null) terminal.close();
                terminal=null;
                throw failure;
            }
        }
        @Override void begin(String key,String request) throws Exception {
            if (terminal==null || !terminal.exists(key,request)) {
                super.begin(key,request);
                return;
            }
            LoggerFactory.getLogger(Decoder.class).info("qwen_visual_terminal_reused request={}",key);
            markDelivered();
        }
        @Override void finish(String key,ArrayNode selected,JsonNode delta) throws Exception {
            selectDecodeKey(key);
            String frozen=input.value();
            JsonNode request=EmbeddedJob.JSON.readTree(frozen);
            ObjectNode reply=EmbeddedJob.JSON.createObjectNode().put("requestId",key)
                    .put("pid",ProcessHandle.current().pid()).put("generatedTokens",selected.size());
            try {
                if(delta.has("error")) throw new IllegalArgumentException(delta.get("error").asText());
                String content=delta.required("content").textValue();
                var value=EmbeddedJob.JSON.reader().with(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                        .with(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
                        .readTree(content);
                validate(value,request);
                reply.put("content",content);
            } catch(java.io.IOException | IllegalArgumentException invalid){
                reply.put("error",invalid.getMessage());
            }
            if (terminal!=null) {
                terminal.commit(key,frozen,reply);
                progressTerminalCommitted(key);
            }
            output.collect(new StreamRecord<>(reply.toString()));
            markDelivered();
        }
        private void markDelivered() throws Exception {
            published.update(true);
            input.clear();
            clearDecodeState();
        }
        @Override public void close() throws Exception {
            try { super.close(); }
            finally { if (terminal!=null) terminal.close(); }
        }
    }

    /** The single producer is fenced before scanning committed results, so an
     * unknown commit outcome cannot cause duplicate publication on restart. */
    private static final class ResultJournal implements AutoCloseable {
        private final WorkJournal.Writer writer;
        private final Map<String,String> committed=new HashMap<>();

        ResultJournal(WorkJournal.Config broker) throws Exception {
            String scope=broker.topic()+"|"+broker.key();
            writer=new WorkJournal.Writer(broker,"desktop-visual-result-"+
                    EmbeddedJob.hash(scope.getBytes(StandardCharsets.UTF_8)));
            var props=new Properties();
            props.put("bootstrap.servers",broker.bootstrap());
            props.put("enable.auto.commit","false");
            props.put("isolation.level","read_committed");
            props.put("max.partition.fetch.bytes",16<<20);
            var partition=new TopicPartition(broker.topic(),0);
            try(var reader=new KafkaConsumer<>(props,new StringDeserializer(),new StringDeserializer())) {
                reader.assign(List.of(partition));
                reader.seekToBeginning(List.of(partition));
                long end=reader.endOffsets(List.of(partition)).get(partition);
                long deadline=System.nanoTime()+Duration.ofSeconds(60).toNanos();
                while (reader.position(partition)<end) {
                    if (System.nanoTime()>=deadline) throw new java.io.IOException("Timed out reading visual terminal records");
                    for(var record:reader.poll(Duration.ofMillis(100))) {
                        if (!broker.key().equals(record.key())) continue;
                        var row=EmbeddedJob.JSON.readTree(record.value());
                        if (!"VISUAL_REPLY".equals(row.path("kind").asText())) continue;
                        var reply=row.required("body");
                        String key=WorkJournal.id(reply), hash=reply.path("inputSha256").asText("");
                        String before=committed.putIfAbsent(key,hash);
                        if (before!=null && !before.equals(hash)) throw new java.io.IOException("Conflicting visual terminal records");
                    }
                }
            } catch (Exception failure) {
                writer.close();
                throw failure;
            }
        }

        boolean exists(String key,String request) throws Exception {
            String previous=committed.get(key);
            if (previous==null) return false;
            if (!previous.isEmpty() && !previous.equals(digest(request)))
                throw new IllegalStateException("Visual result belongs to a different input " + key);
            return true;
        }

        void commit(String key,String request,ObjectNode reply) throws Exception {
            if (exists(key,request)) return;
            String hash=digest(request);
            reply.put("inputSha256",hash);
            writer.producer.beginTransaction();
            writer.append(WorkJournal.row("VISUAL_REPLY",key,reply));
            writer.producer.commitTransaction();
            committed.put(key,hash);
        }

        private static String digest(String request) throws Exception {
            return WorkJournal.hash(EmbeddedJob.JSON.readTree(request));
        }
        @Override public void close() {writer.close();}
    }

    static void validate(JsonNode value,JsonNode request) {
        if(value==null || !value.isObject()) throw new IllegalArgumentException("Expected visual response object");
        if("score".equals(request.required("phase").asText())){
            int n=request.required("candidateCount").asInt();
            if(n<1 || n>32 || value.size()!=1) throw new IllegalArgumentException("Unexpected scoring response");
            if(n==1) unit(value.path("similarity"));
            else {
                JsonNode scores=value.path("scores");
                if(!scores.isArray() || scores.size()!=n) throw new IllegalArgumentException("Wrong candidate count");
                scores.forEach(VisualJournal::unit);
            }
            return;
        }
        if(value.size()!=5 || !Set.of("support","contradict","uninformative").contains(value.path("verdict").asText())
                || !Set.of("matching_visible_features","conflicting_visible_features","insufficient_visible_detail",
                "viewpoint_or_lighting_change","crop_quality_limits").contains(value.path("reason").asText()))
            throw new IllegalArgumentException("Invalid structured verdict");
        JsonNode confidence=value.required("confidence");
        if(!(confidence.isNull() && "uninformative".equals(value.path("verdict").asText()))) unit(confidence);
        items(value.required("visible_cues"),Set.of("hull_shape","paint_pattern","superstructure","markings","deck_layout"));
        items(value.required("quality_flags"),Set.of("border_truncation","blur","small_subject","poor_exposure_or_contrast",
                "view_change","occluded","low_detector_confidence"));
    }
    private static void items(JsonNode row,Set<String> allowed){
        if(!row.isArray() || row.size()>allowed.size()) throw new IllegalArgumentException("Invalid visual labels");
        for(var item:row) if(!item.isTextual() || !allowed.contains(item.asText())) throw new IllegalArgumentException("Unknown visual label");
    }
    private static void unit(JsonNode n){
        if(!n.isNumber() || !(n.asDouble()>=0 && n.asDouble()<=1)) throw new IllegalArgumentException("Invalid score");
    }

    static final class Publish extends RichMapFunction<String,String> {
        private final WorkJournal.Config broker;
        private final boolean independent;
        private transient WorkJournal.Writer writer;
        Publish(WorkJournal.Config broker,boolean independent){this.broker=broker;this.independent=independent;}
        public void open(OpenContext ctx){if(!independent)writer=new WorkJournal.Writer(broker);}
        public String map(String raw) throws Exception {
            if(independent)return raw;
            JsonNode reply=EmbeddedJob.JSON.readTree(raw);
            writer.append(WorkJournal.row("VISUAL_REPLY",WorkJournal.id(reply),reply));
            return raw;
        }
        public void close(){if(writer!=null)writer.close();}
    }
}
