package cn.ship716.nav.cluster;



import cn.ship716.nav.fusion.RevisionTransport;

import cn.ship716.nav.contract.RevisionReceipt;

import org.apache.kafka.common.header.Header;

import java.util.*;

import org.apache.kafka.clients.producer.ProducerRecord;

import org.apache.kafka.common.TopicPartition;



import java.time.Duration;

import java.util.concurrent.*;



import static cn.ship716.nav.cluster.KafkaSupport.*;



/** A bounded nonblocking mailbox. Kafka I/O runs off the fusion operator thread. */

public final class KafkaRevisionTransport implements RevisionTransport, AutoCloseable {

    private final String bootstrap, scenario, run;
    private final Long runJournalFloor;

    private transient BlockingQueue<Submission> inbox;

    private transient BlockingQueue<String> outgoing;

    private transient ExecutorService io;

    private transient volatile Throwable failure;



    public KafkaRevisionTransport(String bootstrap, String scenario, String run, Long runJournalFloor) {

        this.bootstrap = bootstrap;

        this.scenario = scenario;

        this.run = run;
        this.runJournalFloor = runJournalFloor;

        key(scenario, run);

    }



    public synchronized void open() {

        if (io != null) return;

        inbox = new ArrayBlockingQueue<>(2048);

        outgoing = new ArrayBlockingQueue<>(2048);

        io = Executors.newFixedThreadPool(2, task -> {

            var thread = new Thread(task, "navigation-revision-kafka");

            thread.setDaemon(true);

            return thread;

        });

        io.submit(this::read);

        io.submit(this::write);

    }



    @Override public boolean offerRevision(Submission submission) {

        if (submission == null || submission.command() == null) return false;

        var command = submission.command();

        if (!scenario.equals(command.scenarioId()) || !run.equals(command.runId())) return false;

        return offerPayload(submission);

    }



    boolean offerPayload(Object payload) {

        open();

        check();

        try { return outgoing.offer(JSON.writeValueAsString(payload)); }

        catch (Exception e) { throw new IllegalArgumentException("Invalid Kafka revision payload", e); }

    }



    @Override public Submission pollRevision(String scenarioId, String runId) {

        if (!scenario.equals(scenarioId) || !run.equals(runId)) return null;

        open();

        check();

        return inbox.poll();

    }



    public List<RevisionReceipt> loadCommittedReceipts() {

        try (var consumer = consumer(bootstrap)) {

            var partitions = consumer.partitionsFor(SLOW, Duration.ofSeconds(15)).stream()

                    .map(p -> new TopicPartition(SLOW, p.partition())).toList();

            if (partitions.isEmpty()) return List.of();

            var beginning = consumer.beginningOffsets(partitions, Duration.ofSeconds(15));

            var ends = consumer.endOffsets(partitions, Duration.ofSeconds(15));

            consumer.assign(partitions);

            var result = new ReceiptIndex<RevisionReceipt>(Comparator.comparing(RevisionReceipt::finalized)
                    .thenComparing(r -> r.revisionId() != null)
                    .thenComparing(RevisionReceipt::emittedAtUs));
            var cache=LiveJournalIndex.open(bootstrap,scenario,run,runJournalFloor);
            var active = new HashSet<TopicPartition>();

            for (var partition : partitions) {

                long start = journalScanStart(runJournalFloor, partition, partitions.size(),
                        beginning.get(partition), ends.get(partition));

                var cached=cache==null?null:cache.load(beginning.get(partition),ends.get(partition));
                if(cached!=null){
                    for(var row:cached.required("rows")){
                        var receipt=parseCommittedReceipt(key(scenario,run),row.required("journal").asText(),row.required("value").asText(),scenario,run);
                        if(receipt!=null)result.add(key(scenario,run),receipt.commandId(),receipt.revisionId(),null,receipt);
                    }
                    start=cached.required("next").longValue();
                }
                org.slf4j.LoggerFactory.getLogger(getClass()).info("receipt_read_cursor run={} cache={} seek={} end={}",run,cached!=null,start,ends.get(partition));
                if (start >= ends.get(partition)) continue;

                consumer.seek(partition, start);

                active.add(partition);

            }



            long lastProgress = System.nanoTime();

            while (!active.isEmpty()) {

                boolean progressed = false;

                for (var record : consumer.poll(Duration.ofMillis(100))) {

                    var partition = new TopicPartition(record.topic(), record.partition());

                    var end = ends.get(partition);

                    if (end == null || record.offset() >= end) continue;

                    progressed = true;

                    String journal = null;

                    for (Header header : record.headers().headers("journal")) journal = header.value() == null ? null
                            : new String(header.value(), java.nio.charset.StandardCharsets.UTF_8);

                    var receipt = parseCommittedReceipt(record.key(), journal, record.value(), scenario, run);

                    if (receipt != null) result.add(key(scenario, run), receipt.commandId(), receipt.revisionId(), null, receipt);

                }

                var completed = new ArrayList<TopicPartition>();

                for (var partition : active) if (consumer.position(partition) >= ends.get(partition)) completed.add(partition);

                if (!completed.isEmpty()) {

                    consumer.pause(completed);

                    active.removeAll(completed);

                    progressed = true;

                }

                if (progressed) lastProgress = System.nanoTime();

                else if (System.nanoTime() - lastProgress >= Duration.ofSeconds(30).toNanos())

                    throw new IllegalStateException("Timed out scanning committed receipts");

            }

            return result.values().stream().sorted(Comparator.comparingLong(RevisionReceipt::emittedAtUs)
                    .thenComparingLong(RevisionReceipt::eventTimeUs).thenComparing(RevisionReceipt::commandId)).toList();

        } catch (Exception e) { throw new IllegalStateException("Could not load committed receipts", e); }

    }



    static RevisionReceipt parseCommittedReceipt(String recordKey, String journal, String payload,

                                                   String expectedScenario, String expectedRun) {

        try {
            if (!matchesRunKey(recordKey, expectedRun, expectedScenario)
                    || !("receipts".equals(journal) || "receipt".equals(journal))) return null;
            var body = readObject(payload);
            if (body == null) return null;
            var node = (com.fasterxml.jackson.databind.node.ObjectNode) normalized(body);
            if (node.path("revisionReceipt").isObject()) {
                var envelope = node;
                if ((envelope.hasNonNull("scenarioId") && !expectedScenario.equals(envelope.path("scenarioId").asText()))
                        || (envelope.hasNonNull("runId") && !expectedRun.equals(envelope.path("runId").asText()))) return null;
                node = (com.fasterxml.jackson.databind.node.ObjectNode) envelope.get("revisionReceipt");
                for (String name : List.of("scenarioId", "runId", "clipId", "eventTimeUs", "emittedAtUs",
                        "revisionId", "scope", "canonicalEntityIds", "beforeVersions", "afterVersions", "rollbackOf", "finalized")) {
                    if (!node.has(name) && envelope.has(name)) node.set(name, envelope.get(name));
                }
            }
            if (receiptPriority(node) != 2 || !node.path("commandId").isTextual()
                    || node.path("commandId").asText().isBlank()
                    || !expectedScenario.equals(node.path("scenarioId").asText())
                    || !expectedRun.equals(node.path("runId").asText())) return null;
            node.put("status", status(node));
            return decode(node, RevisionReceipt.class);
        } catch (Exception invalidRecord) { return null; }
    }

    static Submission parseSubmission(String recordKey, String payload, String scenario, String run) {
        if (!matchesRunKey(recordKey, run, scenario)) return null;
        var body = readObject(payload);
        if (body == null) return null;
        try {
            var submission = decode(body, Submission.class);
            if (submission.reviewId() == null || submission.reviewId().isBlank()) return null;
            var command = submission.command();
            return command == null || (scenario.equals(command.scenarioId()) && run.equals(command.runId()))
                    ? submission : null;
        } catch (com.fasterxml.jackson.core.JsonProcessingException invalidRecord) { return null; }
    }
    private void read() {

        try (var consumer = consumer(bootstrap)) {

            var partitions = consumer.partitionsFor(REVISION, Duration.ofSeconds(15)).stream()

                    .map(p -> new TopicPartition(REVISION, p.partition())).toList();

            if (partitions.isEmpty()) throw new IllegalStateException("Missing " + REVISION);

            consumer.assign(partitions);

            consumer.seekToBeginning(partitions);

            while (!Thread.currentThread().isInterrupted()) {

                for (var record : consumer.poll(Duration.ofMillis(100))) {

                    var submission = parseSubmission(record.key(), record.value(), scenario, run);
                    if (submission == null) continue;
                    if (!inbox.offer(submission)) throw new IllegalStateException("Revision mailbox exhausted");

                }

            }

        } catch (Exception e) { if (!Thread.currentThread().isInterrupted()) failure = e; }

    }



    private void write() {

        try (var producer = producer(bootstrap)) {

            while (!Thread.currentThread().isInterrupted()) {

                String body = outgoing.take();

                producer.send(new ProducerRecord<>(REVISION, key(scenario, run), body)).get();

            }

        } catch (InterruptedException e) { Thread.currentThread().interrupt(); }

        catch (Exception e) { failure = e; }

    }



    private void check() {

        if (failure != null) throw new IllegalStateException("Kafka revision transport failed", failure);

    }



    @Override public synchronized void close() {

        if (io != null) io.shutdownNow();

    }

}



