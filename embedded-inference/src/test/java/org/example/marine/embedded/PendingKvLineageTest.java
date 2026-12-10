package org.example.marine.embedded;

import java.util.ArrayList;
import java.util.List;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.streaming.api.operators.OperatorSnapshotFinalizer;
import org.apache.flink.streaming.api.operators.OperatorSnapshotFutures;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;

class PendingKvLineageTest {
    private static AsyncKvCheckpointFiles files(Path root) throws Exception {
        return new AsyncKvCheckpointFiles(Files.createDirectory(root.resolve("objects")).toUri().toString(),
                root.resolve("stage"), "job", "op", 0, "attempt", 10000, true);
    }

    private static String member(AsyncKvCheckpointFiles.Ticket ticket, ObjectNode ready, String key,
                                 int selected, String parent) throws Exception {
        String stage = key + "/verdict";
        var tokens = EmbeddedJob.JSON.createArrayNode();
        for (int n = 0; n < selected; n++) tokens.add(n + 40);
        int prompt = 8, end = prompt + selected - 1;
        int start = parent == null ? 0 : EmbeddedJob.JSON.readTree(parent).required("end").asInt();
        var meta = EmbeddedJob.JSON.createObjectNode().put("stageId", stage).put("requestId", key)
                .put("kind", start == 0 ? "baseline" : "delta").put("start", start).put("end", end)
                .put("phase", "decode").put("kvEnd", end).put("promptLength", prompt)
                .put("kvCoveredOutputTokens", selected - 1).put("format", "test").put("prefix", "a".repeat(64))
                .put("modelSha256", "b".repeat(64)).put("inputSha256", "c".repeat(64));
        String ref = ticket.incrementalReference(key, stage, tokens.toString(), meta.toString(), parent);
        if (ready != null) {
            byte[] data = new byte[end-start];
            Files.write(ticket.localDirectory().resolve(key + ".kv"), data);
            var object = ready.withArray("objects").addObject().put("stageId", stage).put("file", key + ".kv")
                    .put("bytes", data.length).put("sha256", EmbeddedJob.hash(data));
            object.set("metadata", meta);
        }
        return ref;
    }

    private static OperatorSnapshotFutures bind(AsyncKvCheckpointFiles files, long checkpoint) {
        var state = new OperatorSnapshotFutures();
        files.bind(checkpoint, state);
        return state;
    }

    @Test void pendingParentFailsBeforeChildSubmitAndBind(@TempDir Path root) throws Exception {
        try (var files = files(root)) {
            var parent = files.reserve(1);
            String base = member(parent, null, "A", 1, null);
            files.submit(parent);
            var child = files.reserve(2);
            assertTrue(child.pinPendingParent("A/verdict", base));
            member(child, null, "A", 2, base);
            files.abort(1);
            files.submit(child);
            var failure = assertThrows(Exception.class, () -> OperatorSnapshotFinalizer.create(bind(files, 2)));
            assertTrue(failure.toString().contains("Aborted KV checkpoint 2") ||
                    (failure.getCause() != null && failure.getCause().toString().contains("Aborted KV checkpoint 2")), failure::toString);
            assertFalse(Files.exists(Path.of(URI.create(child.manifestUri()))));
        }
    }

    @Test void mixedTicketCannotSupplyItsIndependentSlotAsAThirdLevelParent(@TempDir Path root) throws Exception {
        try (var files = files(root)) {
            var c1 = files.reserve(1);
            String baseA = member(c1, null, "A", 1, null);
            String baseB = member(c1, null, "B", 1, null);
            files.submit(c1);
            var c2 = files.reserve(2);
            assertTrue(c2.pinPendingParent("A/verdict", baseA));
            member(c2, null, "A", 2, baseA);
            assertTrue(c2.pinPendingParent("B/verdict", baseB));
            String newBaseB = member(c2, null, "B", 2, null);
            files.submit(c2);
            var c3 = files.reserve(3);
            assertFalse(c3.pinPendingParent("B/verdict", newBaseB));
            // Rebaselining B drops its provisional offer even if C1 fails during freeze.
            assertTrue(c3.pinPendingParent("B/verdict", baseB));
            files.abort(1);
            var ready = EmbeddedJob.JSON.createObjectNode().put("checkpoint", 3);
            member(c3, ready, "B", 3, null);
            Files.writeString(c3.localDirectory().resolve("ready.json"), ready.toString());
            files.submit(c3);
            assertThrows(Exception.class, () -> OperatorSnapshotFinalizer.create(bind(files, 2)));
            OperatorSnapshotFinalizer.create(bind(files, 3));
            assertFalse(Files.exists(Path.of(URI.create(c2.manifestUri()))));
            assertTrue(Files.isRegularFile(Path.of(URI.create(c3.manifestUri()))));
        }
    }

    @Test void firstBaselineMayBeSelectedBeforeGlobalCompletion() throws Exception {
        var history = new QwenOperator.IncrementalHistory();
        history.candidate(1, "B[0,49)", true);
        assertNull(history.committed);
        var pins = new ArrayList<Long>();
        assertEquals("B[0,49)", history.asyncParent(2, (id, ref) -> {
            pins.add(id);
            return true;
        }));
        assertEquals(List.of(1L), pins);
        history.candidate(2, "B+D[49,54)", false);
        assertTrue(history.complete(1));
        assertEquals("B[0,49)", history.committed);
        assertTrue(history.complete(2));
        assertEquals("B+D[49,54)", history.committed);
    }

    @Test void unresolvedDeltaAndSameOrLaterCutAreNeverConsidered() throws Exception {
        var history = new QwenOperator.IncrementalHistory();
        history.candidate(1, "base");
        history.complete(1);
        history.candidate(2, "delta", false);
        history.candidate(3, "reuse", false);
        history.candidate(4, "baseline of the current barrier", true);
        history.candidate(5, "future", true);
        assertEquals("base", history.asyncParent(4, (id, ref) -> {
            throw new AssertionError("Unexpected pending parent " + id);
        }));
    }

    @Test void abortedOrSubsumedBaseNeverBecomesCommittedOnLateNotification() throws Exception {
        var history = new QwenOperator.IncrementalHistory();
        history.candidate(0, "last good checkpoint");
        history.complete(0);
        history.candidate(1, "parent", true);
        history.candidate(2, "child delta", false);
        history.abort(1);
        history.abort(2);
        assertFalse(history.complete(1));
        assertFalse(history.complete(2));
        history.candidate(3, "unconfirmed", true);
        assertFalse(history.complete(4));
        assertFalse(history.complete(3));
        assertEquals("last good checkpoint", history.asyncParent(5, (id, ref) -> {
            throw new AssertionError("Aborted or subsumed parent " + id);
        }));
    }

    @Test void storageCanRefuseAProvisionalPinWithoutLosingCommittedFallback() throws Exception {
        var history = new QwenOperator.IncrementalHistory();
        history.candidate(3, "fresh baseline", true);
        assertNull(history.asyncParent(4, (id, ref) -> false));
        history.committed = "restored";
        assertEquals("restored", history.asyncParent(4, (id, ref) -> false));
        history.abort(4);
        assertTrue(history.complete(3));
        assertEquals("fresh baseline", history.committed);
    }
}
