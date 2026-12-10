package org.example.marine.embedded;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;

class SyncVisualIncrementalTest {
    @TempDir Path directory;
    private final SingleRequestDecode.Identity first = new SingleRequestDecode.Identity("slot-key-1", "work1", "visual1");
    private final SingleRequestDecode.Identity second = new SingleRequestDecode.Identity("slot-key-2", "work2", "visual2");

    @Test void mixedVllmSupportsElevenSlotsAndASingleSlotFullSnapshot() {
        var c = EmbeddedJob.JSON.createObjectNode().put("saveKv", true).put("incrementalKv", true)
                .put("inferenceBackend", "vllm").put("vllmMixedInput", true)
                .put("kvSnapshotDirectory", directory.toString());
        QwenOperator.validateIncrementalConfig(c, 11);
        assertThrows(IllegalArgumentException.class, () -> QwenOperator.validateIncrementalConfig(c.put("inferenceBackend", "llama.cpp"), 11));
        c.put("inferenceBackend", "vllm").put("kvSnapshotMaxParts", 0);
        assertThrows(IllegalArgumentException.class, () -> QwenOperator.validateIncrementalConfig(c, 11));
        c.put("incrementalKv", false);
        QwenOperator.validateIncrementalConfig(c, 1);
    }

    private String snapshot(SingleRequestDecode.Identity id, long checkpoint, String committed, int from, int end) throws Exception {
        return IncrementalKvFiles.freeze(id, checkpoint, committed, directory.toString(), tmp -> {
            byte[] bytes = new byte[end - from];
            Files.write(tmp, bytes);
            return EmbeddedJob.JSON.createObjectNode().put("syncKvVersion", 2).put("requestId", id.request())
                    .put("stageId", id.stage()).put("start", from).put("end", end)
                    .put("sha256", EmbeddedJob.hash(bytes)).toString();
        });
    }

    @Test void overlappingBarriersKeepIndependentParentsAcrossSlots() throws Exception {
        var a = new QwenOperator.IncrementalHistory();
        var b = new QwenOperator.IncrementalHistory();
        a.candidate(3, snapshot(first, 3, null, 0, 49));
        b.candidate(3, snapshot(second, 3, null, 0, 28));
        for (var history : List.of(a,b)) {
            assertNull(history.committed);
            assertTrue(history.complete(3));
        }
        String c3a = a.committed, c3b = b.committed;
        a.candidate(4, snapshot(first, 4, c3a, 49, 53));
        String c5 = snapshot(first, 5, a.committed, 49, 54);
        a.candidate(5, c5);
        a.abort(4);
        assertTrue(a.complete(5));
        assertFalse(a.complete(4));
        assertEquals(c5, a.committed);
        var chain = EmbeddedJob.JSON.readTree(c5).required("parts");
        assertEquals(2, chain.size());
        assertEquals(3, chain.get(0).required("checkpoint").asInt());
        assertEquals(5, chain.get(1).required("checkpoint").asInt());
        assertEquals(49, chain.get(1).required("start").asInt());
        assertEquals(5, chain.get(1).required("bytes").asLong());
        assertEquals(c3b, b.committed);
        assertThrows(IllegalStateException.class, () -> snapshot(second, 6, c5, 54, 55));
    }

    @Test void tokenFallbackAndUnchangedBoundaryWriteNoObjects() throws Exception {
        var history = new QwenOperator.IncrementalHistory();
        String base = snapshot(first, 2, null, 0, 50);
        history.candidate(2, base);
        history.complete(2);
        String store = directory.toString();
        assertEquals(base, IncrementalKvFiles.freeze(first, 3, base, store, path -> "{\"reused\":true}"));
        assertThrows(IllegalStateException.class, () -> IncrementalKvFiles.freeze(first, 4, null, store, path -> "{\"reused\":true}"));
        history.candidate(5, IncrementalKvFiles.freeze(first, 5, base, store, path -> "{\"tokenOnly\":true}"));
        assertEquals(base, history.committed);
        history.complete(5);
        assertNull(history.committed);
        try (var files = Files.list(directory)) {
            assertEquals(1, files.filter(p -> p.toString().endsWith(".kv")).count());
        }
    }

    @Test void rejectCrossStageAndInvalidRangeBeforeUploading() throws Exception {
        String base = snapshot(first, 2, null, 0, 40);
        ObjectNode manifest = (ObjectNode) EmbeddedJob.JSON.readTree(base);
        for (String field : List.of("stageId", "requestId")) {
            var other = manifest.deepCopy().put(field, "other");
            assertThrows(IllegalStateException.class, () -> snapshot(first, 3, other.toString(), 40, 45));
        }
        assertThrows(IllegalStateException.class, () -> snapshot(first, 3, base, 41, 45));
        manifest.remove("requestId");
        assertThrows(IllegalStateException.class, () -> snapshot(first, 3, manifest.toString(), 40, 45));
        manifest.remove("syncKvVersion"); // A restored older stage has no requestId.
        IncrementalKvFiles.validateOwner(first.request(), first.stage(), manifest);
        manifest.remove("parts");
        assertThrows(IllegalStateException.class, () -> snapshot(first, 3, manifest.toString(), 40, 45));
    }
}
