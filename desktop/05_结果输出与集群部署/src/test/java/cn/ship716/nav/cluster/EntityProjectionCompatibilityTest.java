package cn.ship716.nav.cluster;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.Test;

import java.util.List;

import static org.junit.Assert.*;

public class EntityProjectionCompatibilityTest {
    private static final ObjectMapper JSON = KafkaSupport.JSON;
    private static final String KEY = "scenario|run";

    @Test public void frameProjectionPreservesRadarProvenanceAndNullCluster() throws Exception {
        var projection = new EntityProjection();
        assertTrue(projection.accept(KEY, JSON.readTree("""
                {"scenarioId":"scenario", "runId":"run", "clipId":"clip", "eventTimeUs":123,
                 "tracks":[{"track":{"targetId":"track-1", "eventTimeUs":123},
                 "associationExplanation":{"method":"JOINT_INDEPENDENT_RADAR",
                    "unmatchedReason":"no_independent_cluster"}, "cluster":null,
                 "radarPrediction":{"rangeM":23,"predictionTimeUs":123},
                 "snapshot":{"snapshotTimeUs":123,"measuredBox":null}}]}
                """)));
        var observation = projection.legacyView("scenario", "run", 123).get("track-1");
        assertNotNull(observation);
        assertEquals("no_independent_cluster", observation.path("associationExplanation").path("unmatchedReason").asText());
        assertTrue(observation.path("cluster").isNull());
        assertEquals(123, observation.path("radarPrediction").path("predictionTimeUs").asLong());
        assertTrue(observation.path("snapshot").path("measuredBox").isNull());
    }

    @Test public void legacyAndVersionedInputsRemainSeparateAndUnknownEnumsFallBack() throws Exception {
        var p = new EntityProjection();
        assertTrue(p.accept(KEY, JSON.readTree("{\"scenario_id\":\"scenario\",\"run_id\":\"run\",\"target_id\":\"old-track\",\"track_phase\":\"UNKNOWN_PHASE\"}")));
        assertTrue(p.accept(KEY + "|root-a", track("old-event", "root-a", "new-track", 1, "CONFIRMED")));
        assertEquals(1, p.view("scenario", "run").legacyTracks().size());
        assertEquals(1, p.view("scenario", "run").confirmedCount());
        assertTrue(p.view("scenario", "run").entities().containsKey("root-a"));
        assertEquals("LEGACY", p.view("scenario", "run").legacyTracks().get("old-track").path("trackPhase").asText());
    }

    @Test public void mergeTombstoneAndStaleVersionsConvergeAcrossArrivalOrders() throws Exception {
        var events = List.of(
                track("a1", "root-a", "member-a", 1, "CONFIRMED"),
                track("b1", "root-b", "member-b", 1, "CONFIRMED"),
                change("merge-1", "root-a", 2, "MERGE_ENTITY", "root-b", "member-b", null),
                change("stale", "root-b", 1, "MERGE_ENTITY", "root-c", "member-c", null),
                change("tombstone-1", "root-b", 3, "TOMBSTONE", null, null, null));
        var forward = new EntityProjection();
        var reverse = new EntityProjection();
        for (var e : events) forward.accept(KEY + "|" + e.path("canonicalEntityId").asText(), e);
        var reversed = new java.util.ArrayList<>(events); java.util.Collections.reverse(reversed);
        for (var e : reversed) reverse.accept(KEY + "|" + e.path("canonicalEntityId").asText(), e);
        assertEquals(forward.view("scenario", "run").entities().keySet(), reverse.view("scenario", "run").entities().keySet());
        assertEquals(forward.view("scenario", "run").aliases(), reverse.view("scenario", "run").aliases());
        assertTrue(forward.view("scenario", "run").entities().containsKey("root-a"));
        assertEquals(2, forward.view("scenario", "run").entities().get("root-a").tracks().size());
        assertTrue(forward.view("scenario", "run").aliases().containsKey("root-b"));
    }

    @Test public void tentativeAndNullUncertaintyStayDistinctFromConfirmedZero() throws Exception {
        var p = new EntityProjection();
        p.accept(KEY + "|tentative-root", track("tentative", "tentative-root", "t-1", 1, "TENTATIVE"));
        p.accept(KEY + "|confirmed-root", track("confirmed", "confirmed-root", "t-2", 1, "CONFIRMED"));
        assertEquals(1, p.view("scenario", "run").confirmedCount());
        assertEquals(2, p.statistics().tentative() + p.statistics().confirmed());
        var unknown = p.view("scenario", "run").entities().get("tentative-root").tracks().get("t-1");
        var zero = p.view("scenario", "run").entities().get("confirmed-root").tracks().get("t-2");
        assertTrue(unknown.get("rangeUncertaintyM") == null || unknown.get("rangeUncertaintyM").isNull());
        assertEquals(0.0, zero.path("rangeUncertaintyM").asDouble(), 0.0);
    }

    @Test public void explicitNumberSurvivesReplayAndCanBeReusedByAnotherCanonicalRoot() throws Exception {
        var projection = new EntityProjection();
        String first = "domain/entity/1", temporary = "domain/entity/2", next = "domain/entity/7";
        var original = numbered("original", first, "main", 1, 1);
        var fragment = numbered("fragment", temporary, "fragment", 2, 2);
        var pending = numbered("pending", next, "new", 5, 0);
        var newVessel = numbered("new-vessel", next, "new", 6, 2);
        var merge = (com.fasterxml.jackson.databind.node.ObjectNode)
                change("merge", first, 2, "MERGE_ENTITY", temporary, "fragment", null);
        merge.put("eventTimeUs", 2).put("emittedAtUs", 4);
        for (var event : List.of(newVessel, pending, fragment, original, merge))
            assertTrue(projection.accept(KEY, event));
        var before = projection.viewAsOf("scenario", "run", 2, 3);
        assertEquals(2, before.entities().get(temporary).tracks().get("fragment").path("operatorNumber").asLong());
        var after = projection.viewAsOf("scenario", "run", 2, 4);
        assertEquals(1, after.entities().get(first).tracks().get("fragment").path("operatorNumber").asLong());
        var unnumbered = projection.viewAt("scenario", "run", 5).entities().get(next).tracks().get("new");
        assertEquals(0, unnumbered.path("operatorNumber").asLong(-1));
        assertTrue(unnumbered.path("publicLabel").isNull());
        var numbered = projection.viewAt("scenario", "run", 6).entities().get(next).tracks().get("new");
        assertEquals(2, numbered.path("operatorNumber").asLong());
        assertEquals("船 #2", numbered.path("publicLabel").asText());
    }

    private static JsonNode numbered(String id, String root, String target, long time, long number) throws Exception {
        var row = (com.fasterxml.jackson.databind.node.ObjectNode) track(id, root, target, 1, "CONFIRMED");
        row.put("eventTimeUs", time).put("emittedAtUs", time);
        ((com.fasterxml.jackson.databind.node.ObjectNode) row.path("track")).put("operatorNumber", number);
        return row;
    }

    @Test public void rejectAndRollbackAreDeterministicOnReplay() throws Exception {
        var p = new EntityProjection();
        var base = track("base", "root-a", "member-a", 1, "CONFIRMED");
        var reject = change("reject-1", "root-a", 2, "REJECT_FALSE_TRACK", null, "member-a", null);
        var rollback = change("rollback-1", "root-a", 3, "ROLLBACK", null, null, "reject-1");
        for (var e : List.of(base, reject, rollback, reject, rollback)) p.accept(KEY + "|root-a", e);
        assertTrue(p.view("scenario", "run").entities().containsKey("root-a"));
        assertEquals(1, p.view("scenario", "run").entities().get("root-a").tracks().size());
        assertEquals(p.view("scenario", "run").entities().keySet(), p.viewAt("scenario", "run", Long.MAX_VALUE).entities().keySet());
    }

    @Test public void splitDoesNotCloneRedAlertAndRollbackRestoresOldAndNewReaderViews() throws Exception {
        var projection = new EntityProjection();
        var parent = (com.fasterxml.jackson.databind.node.ObjectNode) track("parent-t1", "root-a", "t1", 1, "CONFIRMED");
        parent.putObject("alert").put("alertId", "alert-1").put("targetId", "t1")
                .put("active", true).put("level", "RED").put("version", 1);
        var member = track("parent-t2", "root-a", "t2", 1, "CONFIRMED");
        var legacy = JSON.readTree("{\"scenario_id\":\"scenario\",\"run_id\":\"run\",\"target_id\":\"old-legacy\",\"event_time_us\":1}");
        for (var event : List.of(parent, member, legacy)) assertTrue(projection.accept(KEY, event));
        var before = projection.view("scenario", "run");
        assertEquals(java.util.Set.of("root-a"), before.entities().keySet());
        assertEquals(java.util.Set.of("t1", "t2"), before.entities().get("root-a").tracks().keySet());
        assertEquals(java.util.Set.of("old-legacy"), before.legacyTracks().keySet());
        var oldReader = projection.legacyView("scenario", "run", Long.MAX_VALUE);
        assertEquals(java.util.Set.of("old-legacy"), oldReader.keySet());
        String splitRevisionId = "split-revision";
        var split = (com.fasterxml.jackson.databind.node.ObjectNode) change("split-event", "root-a", 2,
                "SPLIT_ENTITY", "branch-b", "t2", null);
        var splitReceipt = split.putObject("revisionReceipt").put("revisionId", splitRevisionId).put("status", "applied");
        splitReceipt.putObject("beforeVersions").put("root-a", 1);
        splitReceipt.putObject("afterVersions").put("root-a", 2).put("branch-b", 2);
        assertTrue(projection.accept(KEY + "|root-a", split));
        var divided = projection.view("scenario", "run");
        assertEquals(java.util.Set.of("root-a", "branch-b"), divided.entities().keySet());
        assertEquals(2, divided.confirmedCount());
        assertEquals(java.util.Set.of("t1"), divided.entities().get("root-a").tracks().keySet());
        assertEquals(java.util.Set.of("t2"), divided.entities().get("branch-b").tracks().keySet());
        assertEquals(java.util.Set.of("alert-1"), divided.entities().get("root-a").alerts().keySet());
        assertTrue(divided.entities().get("branch-b").alerts().isEmpty());
        assertEquals(before.legacyTracks(), divided.legacyTracks());
        assertEquals(oldReader, projection.legacyView("scenario", "run", Long.MAX_VALUE));
        var rollback = JSON.createObjectNode().put("schemaVersion", 2).put("eventId", "rollback-event")
                .put("scenarioId", "scenario").put("runId", "run").put("eventTimeUs", 3)
                .put("canonicalEntityId", "root-a").put("entityVersion", 3);
        var receipt = rollback.putObject("revisionReceipt").put("revisionId", "rollback-revision")
                .put("status", "rolled_back").put("rollbackOf", splitRevisionId);
        receipt.putObject("beforeVersions").put("root-a", 2).put("branch-b", 2);
        receipt.putObject("afterVersions").put("root-a", 3).put("branch-b", 3);
        assertFalse(rollback.has("identityChange"));
        assertTrue(projection.accept(KEY + "|root-a", rollback));
        assertFalse(projection.accept(KEY, rollback));
        var restored = projection.view("scenario", "run");
        assertEquals(before.entities().keySet(), restored.entities().keySet());
        assertEquals(1, restored.confirmedCount());
        assertEquals(java.util.Set.of("t1", "t2"), restored.entities().get("root-a").tracks().keySet());
        assertEquals(before.entities().get("root-a").alerts(), restored.entities().get("root-a").alerts());
        assertEquals(before.aliases(), restored.aliases());
        assertEquals(before.legacyTracks(), restored.legacyTracks());
        assertEquals(oldReader, projection.legacyView("scenario", "run", Long.MAX_VALUE));
        for (long time : new long[] {Long.MAX_VALUE, 2, 1, 3, 0, 2, 3, 1, Long.MAX_VALUE}) {
            var historical = projection.viewAt("scenario", "run", time);
            var expected = time < 1 ? new EntityProjection.View(java.util.Map.of(), java.util.Map.of(), java.util.Map.of())
                    : time < 2 ? before : time < 3 ? divided : restored;
            assertEquals("time=" + time, expected, historical);
            long trackCount = historical.entities().values().stream().mapToLong(entity -> entity.tracks().size()).sum();
            assertEquals(time < 1 ? 0 : 2, trackCount);
            assertEquals(expected.confirmedCount(), historical.confirmedCount());
            assertEquals(time < 1 ? java.util.Map.of() : oldReader,
                    projection.legacyView("scenario", "run", time));
            assertEquals(restored, projection.view("scenario", "run"));
            assertEquals(1, projection.statistics().confirmed());
            assertEquals(0, projection.statistics().tentative());
            assertEquals(1, projection.statistics().legacy());
        }
    }

    @Test public void lateCommitDoesNotRewriteTheOperatorViewOfAnEarlierFrame() throws Exception {
        var projection = new EntityProjection();
        assertTrue(projection.accept(KEY, track("seen-a", "root-a", "target-a", 1, "CONFIRMED")));
        assertTrue(projection.accept(KEY, track("seen-b", "root-b", "target-b", 1, "CONFIRMED")));
        var revision = (com.fasterxml.jackson.databind.node.ObjectNode)
                change("commit-later", "root-a", 2, "MERGE_ENTITY", "root-b", "target-b", null);
        revision.put("emittedAtUs", 5);
        assertTrue(projection.accept(KEY, revision));
        assertEquals(2, projection.viewAsOf("scenario", "run", 2, 3).confirmedCount());
        assertEquals(1, projection.viewAsOf("scenario", "run", 2, 5).confirmedCount());
        assertEquals(1, projection.viewPostCommit("scenario", "run", 1).confirmedCount());
        assertFalse(projection.accept(KEY, revision));
    }

    private static JsonNode track(String id, String root, String target, long version, String phase) throws Exception {
        return JSON.readTree("{\"schemaVersion\":2,\"eventId\":\"" + id + "\",\"scenarioId\":\"scenario\",\"runId\":\"run\",\"clipId\":\"clip\",\"eventTimeUs\":" + version + ",\"canonicalEntityId\":\"" + root + "\",\"entityVersion\":" + version + ",\"track\":{\"targetId\":\"" + target + "\",\"trackPhase\":\"" + phase + "\",\"rangeUncertaintyM\":" + ("t-2".equals(target) ? "0.0" : "null") + "}}");
    }

    private static JsonNode change(String id, String root, long version, String operation, String other,
                                   String member, String rollbackOf) throws Exception {
        String body = "{\"schemaVersion\":2,\"eventId\":\"" + id + "\",\"scenarioId\":\"scenario\",\"runId\":\"run\",\"clipId\":\"clip\",\"eventTimeUs\":" + version + ",\"canonicalEntityId\":\"" + root + "\",\"entityVersion\":" + version + ",\"identityChange\":{\"operation\":\"" + operation + "\",\"survivorEntityId\":\"" + root + "\"" + (other == null ? "" : ",\"otherEntityId\":\"" + other + "\"") + (member == null ? "" : ",\"memberTrackletIds\":[\"" + member + "\"]") + (rollbackOf == null ? "" : ",\"rollbackOf\":\"" + rollbackOf + "\"") + "}}";
        return JSON.readTree(body);
    }
}
