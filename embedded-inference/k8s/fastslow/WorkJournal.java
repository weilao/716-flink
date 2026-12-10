package org.example.marine.embedded;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.*;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.StringSerializer;

/** A run-scoped, single-partition log. A seal refers to acknowledged work records only. */
final class WorkJournal {
    record Config(String bootstrap, String topic, String scenario, String run, String realtimeTopic, Set<String> replayIds)
            implements java.io.Serializable {
        Config(String bootstrap,String topic,String scenario,String run,String realtimeTopic) {
            this(bootstrap,topic,scenario,run,realtimeTopic,Set.of(run));
        }
        Config {
            replayIds=Set.copyOf(replayIds);
            if (bootstrap == null || bootstrap.isBlank()) throw new IllegalArgumentException("Missing bootstrapServers");
            for (String s : List.of(scenario, run, topic, realtimeTopic))
                if (!s.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,126}")) throw new IllegalArgumentException("Invalid Kafka or run name: "+s);
            if (Set.of(topic, realtimeTopic, "nav.revision.v1", "sink.slow.v1").size()!=4)
                throw new IllegalArgumentException("Work, fast output, revision and slow journal require separate topics");
        }
        String key() { return scenario + "|" + run; }
        String revisionKey(String submission) throws Exception {
            if (replayIds.size()==1) return key();
            var wire=EmbeddedJob.JSON.readTree(submission);
            var audit=EmbeddedJob.JSON.readTree(wire.required("observation").asText());
            if (!scenario.equals(audit.required("scenario_id").asText())) throw new IllegalArgumentException("Unexpected revision scenario");
            String replay=audit.required("run_id").asText();
            if (!replayIds.contains(replay)) throw new IllegalArgumentException("Unexpected revision replay "+replay);
            return scenario+"|"+replay;
        }
    }
    static String hash(JsonNode n) throws Exception {
        return EmbeddedJob.hash(EmbeddedJob.sorted(n).toString().getBytes(StandardCharsets.UTF_8));
    }
    static ObjectNode row(String kind, String id, JsonNode body) {
        var row = EmbeddedJob.JSON.createObjectNode().put("schema","fastslow-journal/1").put("kind",kind).put("id",id);
        row.set("body",body);
        return row;
    }
    static String id(JsonNode node) {
        String id = node.required("requestId").asText();
        if (!id.matches("[a-f0-9]{64}")) throw new IllegalArgumentException("Malformed work ID");
        return id;
    }
    static String identity(JsonNode work) throws Exception {
        if (!ReviewWorkflow.isReview(work)) return hash(work);
        ReviewWorkflow.validate((ObjectNode)work);
        return id(work); // Binds the frozen evidence and omits the desktop transport attempt.
    }
    static final class Writer implements AutoCloseable {
        final Config config;
        final KafkaProducer<String,String> producer;
        Writer(Config config) { this(config,null); }
        Writer(Config config,String transaction) {
            this.config = config;
            var props = new Properties();
            props.put("bootstrap.servers", config.bootstrap());
            props.put("acks","all");
            props.put("enable.idempotence","true");
            props.put("max.request.size",16 << 20);
            if (transaction!=null) props.put("transactional.id",transaction);
            producer = new KafkaProducer<>(props,new StringSerializer(),new StringSerializer());
            try {
                if (producer.partitionsFor(config.topic()).size()!=1)
                    throw new IllegalArgumentException("The work journal must have exactly one partition");
                if (transaction!=null) producer.initTransactions();
            } catch (RuntimeException ex) { producer.close(Duration.ZERO); throw ex; }
        }
        long send(String topic, String key, String value, String header) throws Exception {
            var item = new ProducerRecord<String,String>(topic,key,value);
            if (header != null) item.headers().add(new RecordHeader("journal",header.getBytes(StandardCharsets.UTF_8)));
            return producer.send(item).get().offset();
        }
        long append(ObjectNode message) throws Exception {
            return send(config.topic(), config.key(), message.toString(),null);
        }
        public void close() { producer.close(Duration.ofSeconds(10)); }
    }

    static final class Publisher extends AbstractStreamOperator<String>
            implements OneInputStreamOperator<String,String>, BoundedOneInput {
        private final Config config;
        private transient Writer writer;
        private transient ListState<String> saved;
        private transient ObjectNode identities;
        private transient long lastOffset;
        Publisher(Config config) { this.config = config; }
        @Override public void initializeState(StateInitializationContext ctx) throws Exception {
            super.initializeState(ctx);
            saved = ctx.getOperatorStateStore().getListState(new ListStateDescriptor<>("work-manifest-v1",String.class));
            identities = EmbeddedJob.JSON.createObjectNode();
            lastOffset = -1;
            for (String s : saved.get()) {
                JsonNode state = EmbeddedJob.JSON.readTree(s);
                identities.setAll((ObjectNode)state.required("ids"));
                lastOffset = Math.max(lastOffset,state.required("offset").asLong());
            }
        }
        @Override public void open() throws Exception { super.open(); writer = new Writer(config); }
        @Override public void processElement(StreamRecord<String> r) throws Exception {
            JsonNode work = EmbeddedJob.JSON.readTree(r.getValue());
            String id = id(work), digest = identity(work);
            if (identities.has(id)) {
                if (!digest.equals(identities.get(id).asText())) throw new IllegalStateException("Conflicting work: "+id);
                if (ReviewWorkflow.isReview(work))
                    lastOffset=writer.append(row("ATTEMPT",id,work.at("/evidence/reviewInput/attemptId")));
                return;
            }
            lastOffset = writer.append(row("WORK",id,work));
            identities.put(id,digest);
        }
        @Override public void snapshotState(StateSnapshotContext ctx) throws Exception {
            super.snapshotState(ctx);
            saved.update(List.of(EmbeddedJob.JSON.createObjectNode().put("offset",lastOffset).set("ids",identities).toString()));
        }
        @Override public void endInput() throws Exception {
            writer.append(row("SEALED","",EmbeddedJob.JSON.createObjectNode().put("count",identities.size())
                    .put("digest",hash(identities)).put("lastWorkOffset",lastOffset)));
        }
        @Override public void close() throws Exception { try { if (writer!=null) writer.close(); } finally { super.close(); } }
    }

    /** Publish the durable outcome before marking work delivered. Duplicate external events retain their IDs. */
    static final class Output extends org.apache.flink.api.common.functions.RichMapFunction<String,String> {
        private final Config config;
        private final String lane;
        private transient Writer writer;
        Output(Config config,String lane) { this.config=config; this.lane=lane; }
        @Override public void open(OpenContext context) { writer = new Writer(config); }
        @Override public String map(String value) throws Exception {
            JsonNode data = EmbeddedJob.JSON.readTree(value);
            switch (lane) {
                case "fast" -> writer.send(config.realtimeTopic(),config.key(),value,null);
                case "receipt" -> {
                    // The desktop journal owns the externally visible receipt and its commit outbox.
                    if (data.path("finalized").asBoolean()
                            && config.scenario().equals(data.path("scenarioId").asText())
                            && config.replayIds().contains(data.path("runId").asText()))
                        writer.append(row("RECEIPT",data.required("commandId").asText(),data));
                }
                case "report" -> writer.append(row("REPORT_DONE",id(data),data));
                case "decision" -> {
                    String id=id(data);
                    // The desktop authority consumes Submission with the original attempt ID.
                    String submission=data.required("submission").toString();
                    writer.send("nav.revision.v1",config.revisionKey(submission),submission,null);
                    writer.append(row("REVIEW_DONE",id,data));
                }
                default -> throw new IllegalStateException(lane);
            }
            return value;
        }
        @Override public void close() { if (writer!=null) writer.close(); }
    }
}
