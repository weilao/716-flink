package org.example.marine.embedded;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletableFuture;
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
        private final String runtimeConfig;
        private transient ResultJournal terminal;
        Decoder(StreamOperatorParameters<String> p,MailboxExecutor mailbox,String cfg,String version,
                WorkJournal.Config broker,boolean independent){
            super(p,mailbox,cfg,version);
            this.broker=broker;this.independent=independent;
            this.runtimeConfig=cfg;
        }
        @Override public void open() throws Exception {
            if (!independent) {
                super.open();
                return;
            }
            var config=EmbeddedJob.JSON.readTree(runtimeConfig);
            var opened=new CompletableFuture<ResultJournal>();
            var opener=new Thread(() -> {
                try { opened.complete(new ResultJournal(broker,config)); }
                catch (Throwable failure) { opened.completeExceptionally(failure); }
            },"visual-result-journal-open");
            opener.setDaemon(true);
            opener.start();
            boolean nativeOpened=false;
            try {
                super.open();
                nativeOpened=true;
                terminal=opened.get();
                terminal.committed.keySet().forEach(this::progressTerminalCommitted);
            } catch (Exception | Error failure) {
                opened.thenAccept(ResultJournal::close);
                if (nativeOpened) {
                    try { super.close(); }
                    catch (Exception cleanup) { failure.addSuppressed(cleanup); }
                }
                if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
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
        private final String receiptTopic;

        ResultJournal(WorkJournal.Config broker,JsonNode config) throws Exception {
            String scope=broker.topic()+"|"+broker.key();
            receiptTopic=config.path("visualReceiptIndex").asBoolean(false) ? broker.topic()+".visual-receipts" : null;
            writer=new WorkJournal.Writer(broker,"desktop-visual-result-"+
                    EmbeddedJob.hash(scope.getBytes(StandardCharsets.UTF_8)));
            long started=System.nanoTime();
            try {
                boolean indexed=receiptTopic!=null && scan(broker,receiptTopic,true,0);
                if (!indexed) {
                    JsonNode offset=config.get("visualWorkStartOffset");
                    if (offset!=null && (!offset.isIntegralNumber() || !offset.canConvertToLong() || offset.asLong()<0))
                        throw new IllegalArgumentException("Invalid visualWorkStartOffset");
                    scan(broker,broker.topic(),false,offset==null ? 0 : offset.asLong());
                    if (receiptTopic!=null) {
                        writer.producer.beginTransaction();
                        for (var entry:committed.entrySet()) publishReceipt(entry.getKey(),entry.getValue());
                        sendReceipt("",EmbeddedJob.JSON.createObjectNode().put("kind","VISUAL_INDEX_READY"));
                        writer.producer.commitTransaction();
                    }
                }
                LoggerFactory.getLogger(ResultJournal.class).info("qwen_visual_terminal_scan indexed={} receipts={} elapsedMs={}",
                        indexed,committed.size(),(System.nanoTime()-started)/1_000_000);
            } catch (Exception failure) {
                writer.close();
                throw failure;
            }
        }

        private boolean scan(WorkJournal.Config broker,String topic,boolean index,long from) throws Exception {
            var props=new Properties();
            props.put("bootstrap.servers",broker.bootstrap());
            props.put("enable.auto.commit","false");
            props.put("isolation.level","read_committed");
            props.put("max.partition.fetch.bytes",16<<20);
            var partition=new TopicPartition(topic,0);
            boolean initialized=false;
            try(var reader=new KafkaConsumer<>(props,new StringDeserializer(),new StringDeserializer())) {
                if (reader.partitionsFor(topic).size()!=1)
                    throw new IllegalArgumentException("The visual journal must have exactly one partition");
                reader.assign(List.of(partition));
                long earliest=reader.beginningOffsets(List.of(partition)).get(partition);
                long end=reader.endOffsets(List.of(partition)).get(partition);
                if (from>end) throw new java.io.IOException("Visual work start is beyond the committed journal");
                reader.seek(partition,Math.max(from,earliest));
                long deadline=System.nanoTime()+Duration.ofSeconds(60).toNanos();
                while (reader.position(partition)<end) {
                    if (System.nanoTime()>=deadline) throw new java.io.IOException("Timed out reading visual terminal records");
                    for(var record:reader.poll(Duration.ofMillis(100))) {
                        if (record.offset()>=end || record.value()==null ||
                                !(index ? record.key()!=null && record.key().startsWith(broker.key()+"|") : broker.key().equals(record.key())))
                            continue;
                        if (!index && !isReply(record.value())) continue;
                        var row=EmbeddedJob.JSON.readTree(record.value());
                        if (index && "VISUAL_INDEX_READY".equals(row.path("kind").asText())
                                && record.key().equals(broker.key()+"|")) {
                            initialized=true;
                            continue;
                        }
                        if (!"VISUAL_REPLY".equals(row.path("kind").asText()))
                            throw new java.io.IOException("Unexpected record in the visual receipt index");
                        var reply=index ? row : row.required("body");
                        String key=WorkJournal.id(reply), hash=reply.path("inputSha256").asText("");
                        if (index && !record.key().equals(broker.key()+"|"+key))
                            throw new java.io.IOException("Visual receipt key does not match the result");
                        String before=committed.putIfAbsent(key,hash);
                        if (before!=null && !before.equals(hash)) throw new java.io.IOException("Conflicting visual terminal records");
                    }
                }
            }
            return initialized;
        }

        private static boolean isReply(String json) throws java.io.IOException {
            try (var parser=EmbeddedJob.JSON.getFactory().createParser(json)) {
                if (parser.nextToken()!=com.fasterxml.jackson.core.JsonToken.START_OBJECT) return false;
                while (parser.nextToken()==com.fasterxml.jackson.core.JsonToken.FIELD_NAME) {
                    boolean kind="kind".equals(parser.currentName());
                    parser.nextToken();
                    if (kind) return "VISUAL_REPLY".equals(parser.getValueAsString());
                    parser.skipChildren();
                }
                return false;
            }
        }

        private void sendReceipt(String key,ObjectNode value) throws Exception {
            writer.send(receiptTopic,writer.config.key()+"|"+key,value.toString(),null);
        }

        private void publishReceipt(String key,String hash) throws Exception {
            sendReceipt(key,EmbeddedJob.JSON.createObjectNode().put("kind","VISUAL_REPLY")
                    .put("requestId",key).put("inputSha256",hash));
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
            if (receiptTopic!=null) publishReceipt(key,hash);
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
        if ("inspection".equals(request.path("phase").asText())) {
            if (value.size()!=6 || !Set.of("vessel","non_vessel","uncertain").contains(value.path("verdict").asText())
                    || !Set.of("motorboat","cargo","passenger","fishing","other","unknown").contains(value.path("vessel_type").asText())
                    || !Set.of("bow","stern","side","oblique","unknown").contains(value.path("aspect").asText())
                    || !Set.of("clear","partial","insufficient").contains(value.path("visibility").asText())
                    || !Set.of("visible_wake","occluded","none","unknown").contains(value.path("risk_cue").asText()))
                throw new IllegalArgumentException("Invalid vessel inspection");
            unit(value.required("confidence"));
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
