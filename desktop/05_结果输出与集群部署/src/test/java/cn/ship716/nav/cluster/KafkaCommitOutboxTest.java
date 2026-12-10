package cn.ship716.nav.cluster;

import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.Test;

import java.io.IOException;

import static cn.ship716.nav.cluster.KafkaSupport.*;
import static org.junit.Assert.*;

public class KafkaCommitOutboxTest {
    @Test public void atomicJournalAndEntityDeliveryAcceptsWireNormalizedReplay() throws Exception {
        var payload = JSON.readTree("""
                {"identityChange":{"operation":"MERGE_ENTITY","members":["b"]},
                 "revisionReceipt":{"commandId":"command-1","afterVersions":{"root":2}},
                 "commit":{"sequence":1,"riskAliases":[{"riskEpisodeId":"risk-7","eventTimeUs":900,
                 "targetId":"b","canonicalEntityId":"root","version":4,"transition":"ACTIVE"}]}}
                """);
        var wire = microsecondFields(payload.deepCopy());
        String identity = KafkaCommitOutbox.identity(payload);
        assertEquals(identity, KafkaCommitOutbox.identity(wire));
        var serializer = new StringSerializer();
        var interrupted = new MockProducer<String, String>(true, null, serializer, serializer) {
            @Override public void commitTransaction() {
                abortTransaction();
                throw new KafkaException("stopped before commit");
            }
        };
        try (var outbox = new KafkaCommitOutbox("run", interrupted)) {
            assertThrows(KafkaException.class, () -> outbox.deliver(payload, records(wire.toString())));
            assertTrue(interrupted.history().isEmpty());
        }

        var producer = new MockProducer<String, String>(true, null, serializer, serializer);
        ProducerRecord<String, String> journal;
        try (var outbox = new KafkaCommitOutbox("run", producer)) {
            assertTrue(outbox.deliver(payload, records(wire.toString())));
            assertEquals(2, producer.history().size());
            journal = producer.history().get(0);
            assertEquals(SLOW, journal.topic());
            assertEquals("entities", producer.history().get(1).topic());
        }

        var afterRestart = new MockProducer<String, String>(true, null, serializer, serializer);
        try (var outbox = new KafkaCommitOutbox("run", afterRestart)) {
            assertThrows(IOException.class, () -> outbox.restore(journal.key(),
                    new RecordHeader("authority-sequence", new byte[]{'2'}), journal.value()));
            outbox.restore(journal.key(), journal.headers().lastHeader("authority-sequence"), journal.value());
            assertFalse(outbox.deliver(payload, records(wire.toString())));
            assertTrue(afterRestart.history().isEmpty());
        }
    }

    @Test public void frozenRunFloorIsRetainedAcrossRecoveryAndRejectsUnsafeOffsets() {
        assertEquals("10000", ClusterNavigationJob.parseOptions(new String[]{"--run-journal-start-offset", "10000"})
                .get("run-journal-start-offset"));
        var journal = new org.apache.kafka.common.TopicPartition(SLOW, 0);
        assertEquals(9L, journalScanStart(null, journal, 1, 9, 10_000));
        assertEquals(10_000L, journalScanStart(10_000L, journal, 1, 9, 10_000));
        assertEquals(10_000L, journalScanStart(10_000L, journal, 1, 9, 10_048));
        assertThrows(IllegalArgumentException.class, () -> journalScanStart(10_000L, journal, 1, 10_001, 10_048));
        assertThrows(IllegalArgumentException.class, () -> journalScanStart(10_001L, journal, 1, 9, 10_000));
        assertThrows(IllegalArgumentException.class, () -> journalScanStart(10_000L, journal, 2, 9, 10_000));
    }

    private static java.util.List<ProducerRecord<String, String>> records(String wire) {
        return java.util.List.of(new ProducerRecord<>(SLOW, "run", wire),
                new ProducerRecord<>("entities", "run|root", wire));
    }
}
