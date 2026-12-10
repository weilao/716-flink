package org.example.marine.embedded;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.connector.source.*;
import org.apache.flink.core.io.InputStatus;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

/** Replays model inputs independently of the detector and waits for the exact run manifest. */
final class WorkJournalSource implements Source<String,WorkJournalSource.Split,String> {
    private final WorkJournal.Config config;
    private final boolean bounded;
    WorkJournalSource(WorkJournal.Config config, boolean bounded) { this.config=config; this.bounded=bounded; }
    record Split(String state) implements SourceSplit {
        public String splitId() { return "work-journal-0-v1"; }
    }
    static final class Ledger {
        final ObjectNode seen, kinds, results, receipts, attempts, submissions;
        final ObjectNode finishedVisuals;
        long next;
        JsonNode seal;
        Ledger(String state) throws IOException {
            JsonNode obj = EmbeddedJob.JSON.readTree(state);
            seen = map(obj,"seen"); kinds = map(obj,"kinds"); results = map(obj,"results"); receipts = map(obj,"receipts");
            attempts=map(obj,"attempts"); submissions=map(obj,"submissions");
            finishedVisuals=map(obj,"finishedVisuals");
            next=obj.path("next").asLong(); seal=obj.get("seal");
        }
        private static ObjectNode map(JsonNode obj,String key) {
            return obj.has(key) ? (ObjectNode)obj.get(key) : EmbeddedJob.JSON.createObjectNode();
        }
        String snapshot() {
            ObjectNode obj=EmbeddedJob.JSON.createObjectNode().put("next",next);
            obj.set("seen",seen); obj.set("kinds",kinds); obj.set("results",results); obj.set("receipts",receipts);
            obj.set("attempts",attempts); obj.set("submissions",submissions);
            if (!finishedVisuals.isEmpty()) obj.set("finishedVisuals",finishedVisuals);
            if (seal!=null) obj.set("seal",seal);
            return obj.toString();
        }
        // The cursor and pending work are checkpointed together. Keep recent completions for deduplication.
        // Use broker timestamps so the pruning decision is the same when Kafka records are replayed.
        void trimOnlineVisuals(long now) {
            var entries=finishedVisuals.fields();
            while (entries.hasNext()) {
                var entry=entries.next();
                if (finishedVisuals.size()<=5000 && now-entry.getValue().asLong()<900000) break;
                String id=entry.getKey();
                entries.remove();
                seen.remove(id); kinds.remove(id); results.remove(id);
                receipts.remove(id); attempts.remove(id); submissions.remove(id);
            }
        }
        interface ReplayAttempt { void send(String submission) throws Exception; }
        void reply(String id,ReplayAttempt resend) throws Exception {
            if (!(attempts.get(id) instanceof ObjectNode pending) || !(submissions.get(id) instanceof ObjectNode sent)) return;
            var it=pending.fieldNames();
            while (it.hasNext()) {
                String alias=it.next();
                if (!sent.required("reviewId").asText().equals(alias)) {
                    ObjectNode copy=sent.deepCopy();
                    copy.put("reviewId",alias);
                    ObjectNode audit=(ObjectNode)EmbeddedJob.JSON.readTree(copy.required("observation").asText());
                    copy.put("observation",audit.put("attempt_id",alias).toString());
                    resend.send(copy.toString());
                }
                it.remove();
            }
        }
        String accept(long offset,String wire,ReplayAttempt resend) throws Exception {
            return accept(offset,wire,resend,-1);
        }
        String accept(long offset,String wire,ReplayAttempt resend,long onlineTime) throws Exception {
            JsonNode m=EmbeddedJob.JSON.readTree(wire);
            if (!"fastslow-journal/1".equals(m.path("schema").asText())) throw new IOException("Unknown work journal schema");
            String id=m.required("id").asText(), kind=m.required("kind").asText();
            JsonNode body=m.required("body");
            switch (kind) {
                case "WORK" -> {
                    if (!id.equals(WorkJournal.id(body))) throw new IOException("Work journal identity mismatch");
                    String digest=WorkJournal.identity(body);
                    if (ReviewWorkflow.isReview(body)) {
                        String attempt=body.at("/evidence/reviewInput/attemptId").asText("");
                        if (attempt.isBlank()) throw new IOException("Review lacks a delivery attempt");
                        attempts.withObjectProperty(id).put(attempt,true);
                        reply(id,resend);
                    }
                    if (seen.has(id)) {
                        if (!digest.equals(seen.path(id).asText())) throw new IOException("Conflicting work for "+id);
                        return null;
                    }
                    if (seal!=null) throw new IOException("Unexpected new work beyond the sealed manifest: "+id);
                    String type=body.path("workType").asText("REPORT");
                    if (!Set.of("REPORT","REVIEW","VISUAL").contains(type)) throw new IOException("Unknown workflow "+type);
                    seen.put(id,digest); kinds.put(id,type);
                    return body.toString();
                }
                case "ATTEMPT" -> {
                    if (!"REVIEW".equals(kinds.path(id).asText()) || !body.isTextual() || body.asText().isBlank())
                        throw new IOException("Unbound repeated review attempt");
                    attempts.withObjectProperty(id).put(body.asText(),true);
                    reply(id,resend);
                }
                case "VISUAL_END" -> { seal=body; }
                case "VISUAL_REPLY" -> {
                    if(onlineTime>=0 && !seen.has(id) && id.equals(WorkJournal.id(body))) break;
                    if (!"VISUAL".equals(kinds.path(id).asText()) || !id.equals(WorkJournal.id(body))) throw new IOException("Unbound visual response");
                    results.put(id,false);
                    if(onlineTime>=0 && !finishedVisuals.has(id)) finishedVisuals.put(id,onlineTime);
                }
                case "SEALED" -> {
                    if (body.required("count").asInt()!=seen.size() || !WorkJournal.hash(seen).equals(body.required("digest").asText())
                            || body.required("lastWorkOffset").asLong()>=offset) throw new IOException("Incomplete work manifest");
                    seal=body;
                }
                case "REPORT_DONE", "REVIEW_DONE" -> {
                    String expected = kind.equals("REPORT_DONE") ? "REPORT" : "REVIEW";
                    if (!expected.equals(kinds.path(id).asText()) || !id.equals(WorkJournal.id(body)))
                        throw new IOException("Completion does not match work "+id);
                    boolean needsReceipt = expected.equals("REVIEW") && !body.required("submission").required("command").isNull();
                    if (needsReceipt && !id.equals(body.at("/submission/command/commandId").asText()))
                        throw new IOException("Unbound revision command for "+id);
                    if (results.has(id) && results.get(id).asBoolean()!=needsReceipt) throw new IOException("Conflicting completion for "+id);
                    results.put(id,needsReceipt);
                    if (expected.equals("REVIEW")) {
                        submissions.set(id,body.required("submission")); reply(id,resend);
                    }
                }
                case "RECEIPT" -> {
                    if (!id.equals(body.required("commandId").asText()) || !body.path("finalized").asBoolean())
                        throw new IOException("Unbound or provisional terminal receipt");
                    receipts.put(id,true);
                }
                default -> throw new IOException("Unknown journal event: "+kind);
            }
            return null;
        }
        boolean complete() {
            if (seal==null || results.size()!=seen.size()) return false;
            var it=results.fields();
            while(it.hasNext()) {
                var entry=it.next();
                if (entry.getValue().asBoolean() && !receipts.has(entry.getKey())) return false;
            }
            return true;
        }
    }
    @Override public Boundedness getBoundedness() { return bounded?Boundedness.BOUNDED:Boundedness.CONTINUOUS_UNBOUNDED; }
    @Override public SourceReader<String,Split> createReader(SourceReaderContext ctx) {
        return new SourceReader<>() {
            KafkaConsumer<String,String> consumer;
            WorkJournal.Writer feedback;
            Ledger ledger;
            Iterator<ConsumerRecord<String,String>> buffered = Collections.emptyIterator();
            CompletableFuture<Void> available;
            boolean noMore;
            @Override public void start() { }
            @Override public void addSplits(List<Split> splits) {
                if (splits.size()!=1 || ledger!=null) throw new IllegalStateException("Expected one work partition");
                try { ledger=new Ledger(splits.get(0).state()); } catch(IOException e) { throw new IllegalArgumentException(e); }
                var props=new Properties();
                props.put("bootstrap.servers",config.bootstrap()); props.put("enable.auto.commit","false");
                props.put("isolation.level","read_committed");
                props.put("auto.offset.reset","none"); props.put("max.partition.fetch.bytes",16<<20);
                consumer=new KafkaConsumer<>(props,new StringDeserializer(),new StringDeserializer());
                if (consumer.partitionsFor(config.topic()).size()!=1) throw new IllegalStateException("Work journal needs one partition");
                var tp=new TopicPartition(config.topic(),0);
                consumer.assign(List.of(tp));
                consumer.seek(tp,ledger.next);
            }
            @Override public InputStatus pollNext(ReaderOutput<String> out) throws Exception {
                if (ledger==null) return noMore?InputStatus.END_OF_INPUT:InputStatus.NOTHING_AVAILABLE;
                if (bounded && ledger.complete()) return InputStatus.END_OF_INPUT;
                if (!buffered.hasNext()) buffered=consumer.poll(Duration.ZERO).iterator();
                if (!buffered.hasNext()) return InputStatus.NOTHING_AVAILABLE;
                var record=buffered.next();
                if (config.key().equals(record.key())) {
                    String work=ledger.accept(record.offset(),record.value(),submission->{
                        if (feedback==null) feedback=new WorkJournal.Writer(config);
                        feedback.send("nav.revision.v1",config.revisionKey(submission),submission,null);
                    },bounded?-1:record.timestamp());
                    if (!bounded) ledger.trimOnlineVisuals(record.timestamp());
                    if (work!=null) out.collect(work);
                }
                ledger.next=record.offset()+1;
                return InputStatus.MORE_AVAILABLE;
            }
            @Override public List<Split> snapshotState(long checkpointId) { return ledger==null?List.of():List.of(new Split(ledger.snapshot())); }
            @Override public CompletableFuture<Void> isAvailable() {
                if (buffered.hasNext() || (noMore && ledger==null)) return CompletableFuture.completedFuture(null);
                if (available==null || available.isDone())
                    available=CompletableFuture.runAsync(()->{},CompletableFuture.delayedExecutor(15,TimeUnit.MILLISECONDS));
                return available;
            }
            @Override public void notifyNoMoreSplits() { noMore=true; }
            @Override public void close() { try { if (consumer!=null) consumer.close(Duration.ofSeconds(5)); }
                finally { if (feedback!=null) feedback.close(); } }
        };
    }
    @Override public SplitEnumerator<Split,String> createEnumerator(SplitEnumeratorContext<Split> ctx) {return enumerator(ctx,"new");}
    @Override public SplitEnumerator<Split,String> restoreEnumerator(SplitEnumeratorContext<Split> ctx,String state) { return enumerator(ctx,state); }
    private SplitEnumerator<Split,String> enumerator(SplitEnumeratorContext<Split> ctx,String saved) {
        return new SplitEnumerator<>() {
            String pending=saved;
            @Override public void start() {}
            @Override public void handleSplitRequest(int subtask,String hostname) { addReader(subtask); }
            @Override public void addSplitsBack(List<Split> splits,int subtask) {
                if (!splits.isEmpty()) pending=splits.get(0).state();
                if(ctx.registeredReaders().containsKey(subtask)) addReader(subtask);
            }
            @Override public void addReader(int subtask) {
                if (subtask==0 && !pending.equals("assigned")) {
                    ctx.assignSplit(new Split(pending.equals("new")?"{}":pending),subtask); pending="assigned";
                }
                ctx.signalNoMoreSplits(subtask);
            }
            @Override public String snapshotState(long checkpointId) { return pending; }
            @Override public void close() {}
        };
    }
    private static class Strings implements SimpleVersionedSerializer<String> {
        public int getVersion() { return 1; }
        public byte[] serialize(String s) { return s.getBytes(StandardCharsets.UTF_8); }
        public String deserialize(int v,byte[] b) throws IOException {
            if (v!=1) throw new IOException("Unsupported journal state version "+v);
            return new String(b,StandardCharsets.UTF_8);
        }
    }
    @Override public SimpleVersionedSerializer<String> getEnumeratorCheckpointSerializer(){return new Strings();}
    @Override public SimpleVersionedSerializer<Split> getSplitSerializer() {
        return new SimpleVersionedSerializer<>() {
            public int getVersion(){return 1;}
            public byte[] serialize(Split s){return new Strings().serialize(s.state());}
            public Split deserialize(int v,byte[] b)throws IOException{return new Split(new Strings().deserialize(v,b));}
        };
    }
}

