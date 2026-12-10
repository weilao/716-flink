package cn.ship716.nav.cluster;

import cn.ship716.nav.contract.CommitDeliveryCursor;
import com.fasterxml.jackson.databind.JsonNode;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.nio.charset.StandardCharsets;

import static cn.ship716.nav.cluster.KafkaSupport.*;

/** The Kafka journal is the durable delivery cursor for authoritative identity commits. */
final class KafkaCommitOutbox implements AutoCloseable {
    private final Producer<String, String> producer;
    private final CommitDeliveryCursor cursor = new CommitDeliveryCursor();
    private final String runKey;
    private LiveJournalIndex index;

    KafkaCommitOutbox(String bootstrap, String scenario, String run, Long runJournalFloor) throws IOException {
        runKey = key(scenario, run);
        String transactionId = "navigation-identity-" + UUID.nameUUIDFromBytes(runKey.getBytes(StandardCharsets.UTF_8));
        producer = new KafkaProducer<>(Map.of("bootstrap.servers", bootstrap, "acks", "all",
                "transactional.id", transactionId, "max.block.ms", 10_000,
                "delivery.timeout.ms", 30_000), new StringSerializer(), new StringSerializer());
        try {
            // Fence an earlier writer before reading its last committed delivery.
            producer.initTransactions();
            index=LiveJournalIndex.open(bootstrap,scenario,run,runJournalFloor);
            readCursor(bootstrap, runJournalFloor);
            if(index!=null)index.start();
        } catch (RuntimeException | IOException failure) {
            producer.close(Duration.ZERO);
            throw failure;
        }
    }

    private void readCursor(String bootstrap, Long runJournalFloor) throws IOException {
        try (var consumer = new KafkaConsumer<>(Map.of("bootstrap.servers", bootstrap, "enable.auto.commit", false,
                "isolation.level", "read_committed", "allow.auto.create.topics", false),
                new StringDeserializer(), new StringDeserializer())) {
            var timeout = Duration.ofSeconds(10);
            var partitions = consumer.partitionsFor(SLOW, timeout).stream()
                    .map(p -> new TopicPartition(p.topic(), p.partition())).toList();
            if (partitions.isEmpty()) throw new IOException("Authoritative commit topic has no partitions");
            consumer.assign(partitions);
            var beginning = consumer.beginningOffsets(partitions, timeout);
            var end = consumer.endOffsets(partitions, timeout);
            var positions = new java.util.HashMap<TopicPartition, Long>();
            for (var partition : partitions) {
                long start = journalScanStart(runJournalFloor, partition,
                        partitions.size(), beginning.get(partition), end.get(partition));
                var cached=index==null?null:index.load(beginning.get(partition),end.get(partition));
                if(cached!=null){
                    for(var row:cached.required("rows"))if(row.has("authority"))restore(runKey,
                        new org.apache.kafka.common.header.internals.RecordHeader("authority-sequence",row.required("authority").binaryValue()),row.required("value").asText());
                    start=cached.required("next").longValue();
                }
                org.slf4j.LoggerFactory.getLogger(getClass()).info("outbox_read_cursor key={} cache={} seek={} end={}",runKey,cached!=null,start,end.get(partition));
                consumer.seek(partition, start);
                positions.put(partition, start);
            }
            long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
            while (true) {
                boolean more = false;
                for (var partition : partitions) {
                    long position = Math.min(consumer.position(partition, timeout), end.get(partition));
                    if (position > positions.put(partition, position)) {
                        deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
                    }
                    more |= position < end.get(partition);
                }
                if (!more) break;
                if (System.nanoTime() > deadline)
                    throw new IOException("Authoritative commit cursor made no progress for 60 seconds: " + positions + " of " + end);
                for (var record : consumer.poll(Duration.ofMillis(250))) {
                    if (record.offset() >= end.get(new TopicPartition(record.topic(), record.partition()))) continue;
                    restore(record.key(), record.headers().lastHeader("authority-sequence"), record.value());
                }
            }
        }
        cursor.validate();
    }

    KafkaCommitOutbox(String runKey, Producer<String, String> producer) {
        this.runKey = runKey;
        this.producer = producer;
        producer.initTransactions();
    }

    void restore(String key, Header header, String record) throws IOException {
        if (!runKey.equals(key) || header == null) return;
        var value = JSON.readTree(record);
        long sequence = value.path("commit").path("sequence").asLong();
        if (sequence <= 0 || !Long.toString(sequence).equals(new String(header.value(), StandardCharsets.UTF_8)))
            throw new IOException("Authoritative commit sequence mismatch");
        cursor.restore(sequence, identity(value));
    }

    static String identity(JsonNode payload) throws IOException {
        payload = normalized(payload);
        JsonNode receipt = payload.path("revisionReceipt");
        if (!receipt.hasNonNull("commandId") || !payload.hasNonNull("identityChange"))
            throw new IOException("Missing authoritative commit identity");
        // Normalize the wire clock aliases before comparing a recovered record with replay.
        var versions = new java.util.TreeMap<String, String>();
        receipt.path("afterVersions").fields().forEachRemaining(e -> versions.put(e.getKey(), e.getValue().asText()));
        var risks = new java.util.ArrayList<Object>();
        for (JsonNode risk : payload.path("commit").path("riskAliases")) {
            risks.add(List.of(risk.path("riskEpisodeId").asText(), risk.path("targetId").asText(),
                    risk.path("canonicalEntityId").asText(), risk.path("eventTimeUs").asText(),
                    risk.path("version").asText(), risk.path("transition").asText(), risk.path("reason").asText()));
        }
        return receipt.path("commandId").asText() + "\n" + payload.path("identityChange") + "\n" + versions + "\n" + risks;
    }

    boolean deliver(JsonNode payload, List<ProducerRecord<String, String>> records) throws IOException {
        long sequence = payload.path("commit").path("sequence").asLong();
        return cursor.deliver(sequence, identity(payload), () -> {
            records.get(0).headers().add("authority-sequence", Long.toString(sequence).getBytes(StandardCharsets.UTF_8));
            producer.beginTransaction();
            for (var record : records) producer.send(record);
            // commitTransaction flushes all sends and fails if any record in the batch failed.
            producer.commitTransaction();
        });
    }

    @Override public void close() { if(index!=null)index.close();producer.close(Duration.ofSeconds(5)); }
}
