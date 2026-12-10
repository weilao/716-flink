package cn.ship716.nav.cluster;



import com.fasterxml.jackson.databind.JsonNode;

import org.apache.kafka.clients.consumer.ConsumerRecord;

import org.junit.Rule;

import org.junit.Test;

import org.junit.rules.TemporaryFolder;

import java.io.IOException;

import java.nio.charset.StandardCharsets;

import java.nio.file.*;

import java.util.*;



import static cn.ship716.nav.cluster.KafkaSupport.*;

import static org.junit.Assert.*;



public class KafkaSinkExporterDedupTest {

    @Rule public final TemporaryFolder temp = new TemporaryFolder();

    private static final String RUN_KEY = "scenario|run";



    @Test public void revisionAndSlowReplayExportOneReviewAndOneReceiptByPrimaryKey() throws Exception {

        var h = new Harness();

        String slow = "{\"attemptId\":\"attempt-1\",\"reviewId\":\"review-1\",\"eventTimeUs\":123,\"status\":\"ok\"}";

        String observation = "{\"attempt_id\":\"attempt-1\",\"review_id\":\"review-1\",\"event_time_us\":123,\"status\":\"ok\"}";

        String revision = JSON.createObjectNode().put("reviewId", "attempt-1").put("observation", observation)

                .set("command", JSON.createObjectNode().put("commandId", "review-1")).toString();

        h.accept(SLOW, "reviews", slow);

        h.accept(REVISION, null, revision);

        h.accept(SLOW, "receipts", "{\"review_id\":\"review-1\",\"status\":\"duplicate\",\"reason\":\"checkpoint_replay\"}");

        h.accept(SLOW, "receipts", "{\"command_id\":\"review-1\",\"status\":\"applied\"}");

        h.accept(REVISION, null, revision);

        h.accept(SLOW, "fa_reviews", observation);

        h.accept(SLOW, "receipts", "{\"commandId\":\"review-1\",\"status\":\"duplicate\",\"eventTimeUs\":456}");

        h.finish();

        var review = h.only("fa_reviews");

        assertEquals("attempt-1", review.path("attemptId").asText());

        assertEquals(123, review.path("event_time_us").asInt());

        assertEquals("applied", h.only("receipts").path("status").asText());

        assertEquals("attempt-1", h.only("revision").path("reviewId").asText());

    }



    @Test public void phase2ReviewOnlyAppearsAtAuthorityCheckedObservation() throws Exception {
        var h = new Harness();
        var model = JSON.createObjectNode().put("policy", "phase2_shadow_v1").put("attempt_id", "a")
                .put("review_id", "r").put("event_time_us", 100L).put("decision", "ADVISORY");
        String proposal = JSON.createObjectNode().put("reviewId", "a").put("observation", model.toString()).toString();
        h.accept(REVISION, null, proposal);
        h.accept(SLOW, "fa_reviews", model.toString());
        var checked = model.deepCopy().put("authority_checked", true).put("decision", "ABSTAIN")
                .put("reason", "stale_authority_snapshot").put("decision_visible_at_us", 200L);
        h.accept(SLOW, "fa_reviews", checked.toString());
        h.accept(SLOW, "fa_reviews", checked.toString());
        h.finish();
        var review = h.only("fa_reviews");
        assertEquals("ABSTAIN", review.path("decision").asText());
        assertEquals(200L, review.path("decision_visible_at_us").asLong());
    }

    @Test public void replayKeepsOneOriginalReceiptAndReasonForEachSettledCommand() throws Exception {

        var h = new Harness();

        String rejected = "{\"commandId\":\"reject\",\"status\":\"rejected\",\"reason\":\"evidence_restored\",\"emittedAtUs\":200000}";

        String applied = "{\"commandId\":\"apply\",\"status\":\"applied\",\"reason\":\"RELINK_TRACK\",\"emittedAtUs\":1000000}";

        h.accept(SLOW, "receipts", rejected);

        h.accept(SLOW, "receipts", applied);

        h.accept(SLOW, "receipts", rejected); // Re-emitted verbatim on restore.

        for (String id : List.of("apply", "reject")) {

            h.accept(SLOW, "receipts", JSON.createObjectNode().put("commandId", id)

                    .put("status", "duplicate").put("reason", "checkpoint_replay").toString());

        }

        h.finish();

        assertEquals(List.of(JSON.readTree(rejected), JSON.readTree(applied)), h.read("receipts"));

    }



    @Test public void uniqueLocalRefusalAndSeparateAttemptsOfOneReviewAreNotLost() throws Exception {

        var h = new Harness();

        for (String id : List.of("attempt-1", "attempt-2")) {

            h.accept(SLOW, "reviews", JSON.createObjectNode().put("reviewId", "same-review").put("attemptId", id)

                    .put("eventTimeUs", 10).put("status", "ok").toString());

        }

        String refused = "{\"reviewId\":\"same-review\",\"attemptId\":\"refused\",\"eventTimeUs\":11,\"reason\":\"slow_lane_full\"}";

        h.accept(SLOW, "reviews", refused);

        h.accept(SLOW, "reviews", refused);

        h.finish();

        assertEquals(List.of("attempt-1", "attempt-2", "refused"), h.read("fa_reviews").stream()

                .map(row -> row.path("attemptId").asText()).toList());

        assertEquals("slow_lane_full", h.read("fa_reviews").get(2).path("reason").asText());

    }



    @Test public void legacyReviewIdentityAndAnomaliesAreDeduplicatedWithoutDroppingDistinctEvents() throws Exception {

        var h = new Harness();

        h.accept(SLOW, "reviews", "{\"review_id\":\"legacy\",\"event_time_us\":10}");

        var observation = JSON.createObjectNode().put("reviewId", "legacy").put("eventTimeUs", 10);

        h.accept(REVISION, null, JSON.createObjectNode().put("attemptId", "attempt-1")

                .set("observation", observation).toString());

        h.accept(SLOW, "reviews", "{\"review_id\":\"legacy\",\"event_time_us\":11}");

        var anomaly = JSON.createObjectNode().put("type", "LATE_RADAR").put("clipId", "clip")

                .put("event_time_us", 10).put("detail", "delayed");

        h.accept(SLOW, "anomalies", anomaly.toString());

        anomaly.remove("event_time_us");

        h.accept(SLOW, "anomalies", anomaly.put("eventTimeUs", 10).toString());

        h.accept(SLOW, "anomalies", anomaly.put("eventTimeUs", 11).toString());

        h.finish();

        assertEquals(2, h.read("fa_reviews").size());

        assertEquals(2, h.read("anomalies").size());

    }



    @Test public void replayedRevisionCommandIsWrittenOnceEvenAcrossAttemptEnvelopes() throws Exception {

        var h = new Harness();

        for (String attempt : List.of("a", "b", "b")) {

            h.accept(REVISION, null, JSON.createObjectNode().put("reviewId", attempt)

                    .set("command", JSON.createObjectNode().put("command_id", "command-1")).toString());

        }

        h.finish();

        assertEquals("a", h.only("revision").path("reviewId").asText());

    }



    @Test public void replayedTrackFrameKeepsFirstEvenWhenInferenceMetricsChange() throws Exception {

        var h = new Harness();

        String first = "{\"clipId\":\"clip-a\",\"frameIndex\":7,\"frameRef\":\"frame-7\",\"inference_us\":100,\"detection_http_latency_us\":120}";

        String replay = "{\"clipId\":\"clip-a\",\"frameIndex\":7,\"frameRef\":\"frame-7\",\"inference_us\":900,\"detection_http_latency_us\":950}";

        h.accept(SLOW, "tracks", first); h.accept(SLOW, "tracks", replay); h.finish();

        var row = h.only("tracks"); assertEquals(100, row.path("inference_us").asInt());

        assertEquals(120, row.path("detection_http_latency_us").asInt());

    }



    @Test public void replayedFastAndSlowEventsDeduplicateButDistinctSlowBusinessEventsSurvive() throws Exception {

        var h = new Harness();

        String fast = "{\"type\":\"urgent_alert\",\"targetId\":\"t1\",\"clipId\":\"c1\",\"event_time_us\":10,\"emitted_at_us\":20,\"alert\":{\"alertId\":\"a1\",\"reason\":\"close_range\",\"level\":\"high\"}}";

        h.accept(FAST, null, fast); h.accept(FAST, null, fast.replace("20,", "99,"));

        String update = "{\"type\":\"track_update\",\"targetId\":\"12_clip030/track/7\",\"clipId\":\"12_clip030\",\"event_time_us\":1669618411345420,\"emitted_at_us\":1}";

        String alertA = "{\"type\":\"alert_update\",\"targetId\":\"12_clip030/track/7\",\"clipId\":\"12_clip030\",\"event_time_us\":1669618411345420,\"emitted_at_us\":1,\"alert\":{\"alertId\":\"12_clip030/track/7/alert/1\",\"reason\":\"relink\",\"version\":2}}";

        String alertB = alertA.replace("12_clip030/track/7/alert/1", "12_clip030/track/6/alert/1");

        h.accept(SLOW, "slow", update); h.accept(SLOW, "slow", update.replace("1}", "2}"));

        h.accept(SLOW, "slow", alertA); h.accept(SLOW, "slow", alertA.replace("\"emitted_at_us\":1", "\"emitted_at_us\":2")); h.accept(SLOW, "slow", alertB);

        h.finish(); assertEquals(1, h.read("fast").size()); assertEquals(3, h.read("slow").size());

    }



    @Test public void entitySideChannelExportDeduplicatesAndComputesSummaryAcrossKeyShapes() throws Exception {
        Path directory = temp.newFolder().toPath();
        var summary = new KafkaSinkExporter.Summary();
        var journals = new KafkaSinkExporter.ExportJournals((name, key, payload, body) -> {
            Files.writeString(directory.resolve(name + ".jsonl"), payload + "\n",
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            summary.accept(name, key, body);
        }, true, ENTITY_V2, summary.projection);
        String first = "{\"schemaVersion\":2,\"scenarioId\":\"scenario\",\"runId\":\"run\",\"eventId\":\"e1\",\"eventTimeUs\":10,\"canonicalEntityId\":\"root-a\",\"entityVersion\":1,\"track\":{\"targetId\":\"t1\",\"trackPhase\":\"CONFIRMED\"}}";
        String second = first.replace("e1", "e2").replace("root-a", "root-b").replace("t1", "t2");
        var firstRecord = new ConsumerRecord<>(ENTITY_V2, 0, 0L, RUN_KEY, first);
        journals.accept(firstRecord);
        journals.accept(firstRecord);
        journals.accept(new ConsumerRecord<>(ENTITY_V2, 0, 1L, RUN_KEY + "|root-a", first));
        journals.accept(new ConsumerRecord<>(ENTITY_V2, 0, 2L, RUN_KEY + "|root-b", second));
        String merge = "{\"schemaVersion\":2,\"scenarioId\":\"scenario\",\"runId\":\"run\",\"eventId\":\"merge-event\",\"eventTimeUs\":20,\"canonicalEntityId\":\"root-a\",\"entityVersion\":2,\"identityChange\":{\"operation\":\"MERGE_ENTITY\",\"survivorEntityId\":\"root-a\",\"otherEntityId\":\"root-b\",\"memberTrackletIds\":[\"t2\"]},\"revisionReceipt\":{\"revisionId\":\"rev-m1\",\"commandId\":\"cmd-m1\",\"status\":\"applied\",\"beforeVersions\":{\"root-a\":1,\"root-b\":1},\"afterVersions\":{\"root-a\":2,\"root-b\":2}}}";
        var mergeRecord = new ConsumerRecord<>(ENTITY_V2, 0, 3L, RUN_KEY + "|root-a", merge);
        journals.accept(mergeRecord);
        journals.accept(mergeRecord);
        journals.accept(new ConsumerRecord<>(ENTITY_V2, 0, 4L, RUN_KEY, merge));
        journals.accept(new ConsumerRecord<>(ENTITY_V2, 0, 5L, RUN_KEY + "|root-a",
                merge.replace("merge-event", "merge-replay")));
        long offset = 6;
        for (String status : List.of("waiting", "applied", "rolled_back", "waiting")) {
            String receipt = JSON.createObjectNode().put("revisionId", "rev-m1")
                    .put("commandId", "cmd-m1").put("status", status).toString();
            var record = new ConsumerRecord<>(SLOW, 0, offset++, RUN_KEY, receipt);
            record.headers().add("journal", "receipts".getBytes(StandardCharsets.UTF_8));
            journals.accept(record);
        }
        journals.finish();
        var entities = Files.readAllLines(directory.resolve("entities.jsonl"));
        assertEquals(3, entities.size());
        assertEquals(List.of("e1", "e2", "merge-event"), entities.stream().map(line -> {
            try { return JSON.readTree(line).path("eventId").asText(); }
            catch (IOException e) { throw new java.io.UncheckedIOException(e); }
        }).toList());
        var receipts = Files.readAllLines(directory.resolve("receipts.jsonl"));
        assertEquals(1, receipts.size());
        assertEquals("rolled_back", JSON.readTree(receipts.get(0)).path("status").asText());
        var json = summary.toJson(0L);
        assertEquals(3, json.path("entity_records").asLong());
        assertEquals(1, json.path("confirmed_entities").asLong());
        assertEquals(0, json.path("tentative_entities").asLong());
        assertEquals(0, json.path("legacy_tracks").asLong());
        assertEquals(1, json.path("entity_aliases").asLong());
        var statistics = summary.projection.statistics();
        assertEquals(statistics.confirmed(), json.path("confirmed_entities").asLong());
        assertEquals(statistics.tentative(), json.path("tentative_entities").asLong());
        assertEquals(statistics.legacy(), json.path("legacy_tracks").asLong());
        assertEquals(statistics.aliases(), json.path("entity_aliases").asLong());
        var view = summary.projection.view("scenario", "run");
        assertEquals(Set.of("root-a"), view.entities().keySet());
        assertEquals(Set.of("t1", "t2"), view.entities().get("root-a").tracks().keySet());
        assertEquals(Map.of("root-b", "root-a"), view.aliases());
    }

    @Test public void mixedLegacyAndVersionedStreamsKeepLegacyIsolatedAndPreserveNullUncertainty() throws Exception {
        Path directory = temp.newFolder().toPath();
        var summary = new KafkaSinkExporter.Summary();
        var journals = new KafkaSinkExporter.ExportJournals((name, key, payload, body) -> {
            Files.writeString(directory.resolve(name + ".jsonl"), payload + "\n",
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            summary.accept(name, key, body);
        }, true, ENTITY_V2, summary.projection);
        String legacy = "{\"scenario_id\":\"scenario\",\"run_id\":\"run\",\"event_time_us\":1,\"tracks\":[{\"track\":{\"target_id\":\"old\",\"track_phase\":\"FUTURE_PHASE\"}}]}";
        var legacyRecord = new ConsumerRecord<>(SLOW, 0, 0L, RUN_KEY, legacy);
        legacyRecord.headers().add("journal", "tracks".getBytes(StandardCharsets.UTF_8));
        journals.accept(legacyRecord);
        String tentative = "{\"schemaVersion\":2,\"scenarioId\":\"scenario\",\"runId\":\"run\",\"eventId\":\"tentative\",\"eventTimeUs\":2,\"canonicalEntityId\":\"root-tent\",\"entityVersion\":1,\"track\":{\"targetId\":\"tent\",\"trackPhase\":\"TENTATIVE\",\"rangeUncertaintyM\":null}}";
        String confirmed = tentative.replace("\"tentative\"", "\"confirmed\"")
                .replace("root-tent", "root-conf").replace("\"tent\"", "\"new\"")
                .replace("TENTATIVE", "CONFIRMED");
        journals.accept(new ConsumerRecord<>(ENTITY_V2, 0, 1L, RUN_KEY + "|root-tent", tentative));
        journals.accept(new ConsumerRecord<>(ENTITY_V2, 0, 2L, RUN_KEY + "|root-conf", confirmed));
        var frame = JSON.createObjectNode().put("scenarioId", "scenario").put("runId", "run")
                .put("eventTimeUs", 3);
        frame.putArray("tracks").addObject().set("track", JSON.readTree(confirmed).path("track"));
        var frameRecord = new ConsumerRecord<>(SLOW, 0, 3L, RUN_KEY, frame.toString());
        frameRecord.headers().add("journal", "tracks".getBytes(StandardCharsets.UTF_8));
        journals.accept(frameRecord);
        journals.finish();
        var json = summary.toJson(0L);
        assertEquals(1, json.path("legacy_tracks").asLong());
        assertEquals(1, json.path("confirmed_entities").asLong());
        assertEquals(1, json.path("tentative_entities").asLong());
        var view = summary.projection.view("scenario", "run");
        assertEquals(Set.of("old"), view.legacyTracks().keySet());
        assertEquals("LEGACY", view.legacyTracks().get("old").path("trackPhase").asText());
        assertTrue(view.entities().get("root-conf").tracks().get("new").get("rangeUncertaintyM").isNull());
        var entities = Files.readAllLines(directory.resolve("entities.jsonl"));
        assertEquals(2, entities.size());
        assertTrue(JSON.readTree(entities.get(1)).path("track").get("rangeUncertaintyM").isNull());
        var tracks = Files.readAllLines(directory.resolve("tracks.jsonl"));
        assertEquals(2, tracks.size());
        assertTrue(JSON.readTree(tracks.get(1)).path("tracks").get(0).path("track")
                .get("rangeUncertaintyM").isNull());
    }

    private final class Harness {

        final Path directory = temp.newFolder().toPath();

        final KafkaSinkExporter.ExportJournals journals = new KafkaSinkExporter.ExportJournals((name, key, payload, body) ->

                Files.writeString(directory.resolve(name + ".jsonl"), payload + "\n",

                        StandardOpenOption.CREATE, StandardOpenOption.APPEND), true);

        long offset;



        Harness() throws IOException {}

        void accept(String topic, String name, String payload) throws IOException {

            var record = new ConsumerRecord<>(topic, 0, offset++, RUN_KEY, payload);

            if (name != null) record.headers().add("journal", name.getBytes(StandardCharsets.UTF_8));

            journals.accept(record);

        }

        void finish() throws IOException { journals.finish(); }

        List<JsonNode> read(String name) throws IOException {

            var rows = new ArrayList<JsonNode>();

            for (String line : Files.readAllLines(directory.resolve(name + ".jsonl"))) rows.add(JSON.readTree(line));

            return rows;

        }

        JsonNode only(String name) throws IOException {

            var rows = read(name);

            assertEquals(name, 1, rows.size());

            return rows.get(0);

        }

    }

}