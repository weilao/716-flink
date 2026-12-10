package cn.ship716.nav.cluster;



import cn.ship716.nav.contract.RevisionReceipt;

import org.junit.Test;

import static org.junit.Assert.*;



public class KafkaRevisionTransportTest {

    private static final String KEY = "scenario|run";

    private static final String SCENARIO = "scenario", RUN = "run";



    @Test public void parsesSnakeCaseReceiptWithMicrosecondFields() {

        var r = parse("receipts", "{\"event_time_us\":123,\"emitted_at_us\":456,\"command_id\":\"cmd\",\"scenario_id\":\"scenario\",\"run_id\":\"run\",\"clip_id\":\"clip\",\"target_id\":\"track/1\",\"version\":7,\"status\":\"applied\",\"reason\":\"RELINK_TRACK\"}");

        assertNotNull(r); assertEquals(123L, r.eventTimeUs()); assertEquals(456L, r.emittedAtUs());

        assertEquals("cmd", r.commandId()); assertEquals("scenario", r.scenarioId()); assertEquals("run", r.runId());

        assertEquals("clip", r.clipId()); assertEquals("track/1", r.targetId()); assertEquals(Long.valueOf(7), r.version());

        assertEquals("applied", r.status()); assertEquals("RELINK_TRACK", r.reason());

    }



    @Test public void parsesCamelCaseReceiptAndDuplicateIsNotCommittedReceipt() {

        var r = parse("receipt", "{\"eventTimeUs\":12,\"emittedAtUs\":34,\"commandId\":\"cmd\",\"scenarioId\":\"scenario\",\"runId\":\"run\",\"clipId\":\"clip\",\"targetId\":\"t\",\"version\":2,\"status\":\"rejected\",\"reason\":\"evidence_restored\"}");

        assertNotNull(r); assertEquals(12L, r.eventTimeUs()); assertEquals(34L, r.emittedAtUs());

        assertEquals("evidence_restored", r.reason());

        assertNull(parse("receipts", "{\"commandId\":\"cmd\",\"scenarioId\":\"scenario\",\"runId\":\"run\",\"status\":\"duplicate\"}"));

    }



    @Test public void rejectsInvalidStatusAndBlankOrMissingCommandId() {

        assertNull(parse("receipts", body("bad", "cmd")));

        assertNull(parse("receipts", body("applied", "  ")));

        assertNull(parse("receipts", "{\"status\":\"applied\",\"scenarioId\":\"scenario\",\"runId\":\"run\"}"));

    }



    @Test public void rejectsUnexpectedHeaderKeyAndScenarioOrRun() {

        String good = body("applied", "cmd");

        assertNull(parse("slow", good)); assertNull(parse(null, good));

        assertNull(KafkaRevisionTransport.parseCommittedReceipt("other|run", "receipt", good, SCENARIO, RUN));

        assertNull(KafkaRevisionTransport.parseCommittedReceipt(KEY, "receipt", good.replace("scenario", "else"), SCENARIO, RUN));

        assertNull(KafkaRevisionTransport.parseCommittedReceipt(KEY, "receipt", good.replace("run", "else"), SCENARIO, RUN));

    }



    @Test public void acceptsVersionedTerminalReceiptsAndBothPartitionKeyShapes() {
        String v2 = "{\"schemaVersion\":2,\"commandId\":\"cmd-v2\",\"revisionId\":\"rev-v2\",\"scenarioId\":\"scenario\",\"runId\":\"run\",\"status\":\"rolled_back\",\"scope\":{\"type\":\"ENTITY\"},\"canonicalEntityIds\":[\"entity-a\"],\"beforeVersions\":{\"entity-a\":4},\"afterVersions\":{\"entity-a\":5},\"decisionRef\":\"decision-1\",\"rollbackOf\":\"rev-old\",\"finalized\":true,\"futureExtension\":{\"v\":1}}";
        for (String status : new String[]{"applied", "rejected", "expired", "rolled_back"}) {
            var receipt = KafkaRevisionTransport.parseCommittedReceipt("scenario|run|entity-a", "receipts", v2.replace("rolled_back", status), SCENARIO, RUN);
            assertNotNull(status, receipt);
            assertEquals(status, receipt.status());
            assertEquals("rev-v2", receipt.revisionId());
            assertEquals("rev-old", receipt.rollbackOf());
        }
        assertNotNull(KafkaRevisionTransport.parseCommittedReceipt(KEY, "receipt", body("applied", "legacy"), SCENARIO, RUN));
        assertNull(parse("receipts", body("waiting", "pending")));
        assertNull(parse("receipts", body("duplicate", "dup")));
        assertNull(parse("receipts", body("unknown", "bad")));
    }
    @Test public void receiptIndexLinksLateAliasesAndKeepsHighestTerminalOnReplay() {
        var index = new KafkaSupport.ReceiptIndex<String>((left, right) -> Integer.compare(
                priority(left), priority(right)));
        index.add(RUN, "cmd", null, "waiting", "waiting");
        index.add(RUN, null, "rev", "applied", "applied");
        index.add(RUN, "cmd", "rev", "rolled_back", "rolled_back");
        index.add(RUN, "cmd", "rev", "waiting-replay", "waiting");
        index.add(RUN, "cmd", "rev", "applied-replay", "applied");
        assertEquals(java.util.List.of("rolled_back"), index.values());
    }

    @Test public void preservesBusinessKeysAcrossRevisionJsonRoundTrip() throws Exception {
        var versions = java.util.Map.of("tracklet:river_a/clip_with_underscores/track_1", 7L,
                "entity:river_a/vessel_2", 4L, "entity:riverA/vessel_2", 9L);
        var invariant = new cn.ship716.nav.contract.TargetInvariant(java.util.List.of(), 1L, 2L,
                "digest", versions, versions);
        var command = new cn.ship716.nav.contract.RevisionCommand(SCENARIO, RUN, "track_1", 7L,
                2L, "RELINK_TRACK", null, "clip_with_underscores", "cmd", null, null, null,
                null, null, null, null, null, null, versions, KafkaSupport.JSON.createObjectNode(), null, null, null, invariant);
        var submission = new cn.ship716.nav.fusion.RevisionTransport.Submission("attempt", command, null);
        String json = KafkaSupport.JSON.writeValueAsString(submission);
        assertEquals(submission, KafkaRevisionTransport.parseSubmission(KEY, json, SCENARIO, RUN));
        String snake = json.replace("targetInvariant", "target_invariant")
                .replace("readVersions", "read_versions").replace("writeVersions", "write_versions");
        assertEquals(submission, KafkaRevisionTransport.parseSubmission(KEY, snake, SCENARIO, RUN));
    }

    private static int priority(String status) {
        return switch (status) {
            case "rolled_back" -> 3;
            case "applied" -> 2;
            default -> 1;
        };
    }
    private static String body(String status, String command) {

        return "{\"status\":\"" + status + "\",\"commandId\":\"" + command

                + "\",\"scenarioId\":\"scenario\",\"runId\":\"run\"}";

    }

    private static RevisionReceipt parse(String header, String payload) {

        return KafkaRevisionTransport.parseCommittedReceipt(KEY, header, payload, SCENARIO, RUN);

    }

}

