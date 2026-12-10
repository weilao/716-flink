package org.example.marine.embedded;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class PrefillBoundaryTest {
    private final SingleRequestDecode.Identity id = new SingleRequestDecode.Identity("k", "r", "s");
    private final byte[] savedKv = {1, 2, 3};

    private ObjectNode prefillStep() {
        var result = EmbeddedJob.JSON.createObjectNode().put("done", false).put("phaseRequestId", id.stage());
        result.putArray("tokens");
        return result;
    }

    private void checkSnapshot(SingleRequestDecode.Boundary boundary, boolean discarded, boolean residentPrefill) {
        assertEquals(id, boundary.identity());
        assertEquals(12, boundary.checkpoint());
        if (residentPrefill) {
            assertEquals("[]", boundary.tokens());
            assertEquals("partial-2048", boundary.metadata());
            assertNull(boundary.kv());
        } else {
            assertEquals("[17]", boundary.tokens());
            assertEquals(discarded ? null : "admitted-kv", boundary.metadata());
            assertArrayEquals(discarded ? null : savedKv, boundary.kv());
        }
        assertNull(boundary.result());
    }

    @Test void singleWaitBeforeFirstNewToken() throws Exception {
        checkSingle(false, false);
    }

    @Test void singleDropsCorruptKvWhileRebuildingPrefix() throws Exception {
        checkSingle(true, false);
    }

    @Test void singleFreezesCompletedPrefillWithZeroOutputTokens() throws Exception {
        checkSingle(false, true);
    }

    @Test void preemptionWithdrawsPriorPrefillBoundary() {
        assertFalse(SingleRequestDecode.prefillBoundaryReady(prefillStep().put("prefillEnd", 0), true));
    }

    private void checkSingle(boolean discarded, boolean residentPrefill) throws Exception {
        var run = new SingleRequestDecode(id, "admitted-kv", savedKv);
        var pause = run.requestPause(12);
        var worker = Executors.newSingleThreadExecutor();
        var engine = new SingleRequestDecode.Engine() {
            public String start() { return discarded ? SingleRequestDecode.TOKEN_REPLAY : ""; }
            public JsonNode step() { return residentPrefill ? prefillStep().put("prefillEnd", 2048) : prefillStep(); }
            public SingleRequestDecode.Boundary freeze(SingleRequestDecode.Identity key, long checkpoint, String prefix) {
                assertTrue(residentPrefill);
                return new SingleRequestDecode.Boundary(key, checkpoint, prefix, "partial-2048", null, null);
            }
        };
        try {
            var selected = EmbeddedJob.JSON.createArrayNode();
            if (!residentPrefill) selected.add(17);
            worker.submit(() -> run.run(engine, selected, () -> {}));
            checkSnapshot(run.await(pause, 5000), discarded, residentPrefill);
        } finally {
            run.stop();
            run.release(pause);
            worker.shutdownNow();
            assertTrue(worker.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test void batchedWaitBeforeFirstNewToken() throws Exception {
        checkBatch(false, false);
    }

    @Test void batchDropsCorruptKvWhileRebuildingPrefix() throws Exception {
        checkBatch(true, false);
    }

    @Test void batchFreezesCompletedPrefillWithZeroOutputTokens() throws Exception {
        checkBatch(false, true);
    }

    private void checkBatch(boolean discarded, boolean residentPrefill) throws Exception {
        var initialStep = new CountDownLatch(1);
        var worker = Executors.newSingleThreadExecutor();
        var engine = new BatchRequestDecode.Engine() {
            public String start(String raw, String prefix, byte[] kv, String meta) {
                return discarded ? SingleRequestDecode.TOKEN_REPLAY : "";
            }
            public JsonNode step() {
                initialStep.countDown();
                return EmbeddedJob.JSON.createObjectNode().set(id.key(),
                        residentPrefill ? prefillStep().put("prefillEnd", 2048) : prefillStep());
            }
            public SingleRequestDecode.Boundary freeze(SingleRequestDecode.Identity key, long checkpoint, String prefix) {
                assertTrue(residentPrefill);
                return new SingleRequestDecode.Boundary(key, checkpoint, prefix, "partial-2048", null, null);
            }
        };
        var run = new BatchRequestDecode(engine, result -> {}, failure -> { throw new AssertionError(failure); });
        var selected = EmbeddedJob.JSON.createArrayNode();
        if (!residentPrefill) selected.add(17);
        var slot = new BatchRequestDecode.Stage(id, selected, "admitted-kv", savedKv);
        try {
            run.submit(slot, "request", null);
            worker.submit(run::run);
            assertTrue(initialStep.await(5, TimeUnit.SECONDS));
            checkSnapshot(run.snapshot(List.of(slot), 12, 5000).get(0), discarded, residentPrefill);
        } finally {
            run.stop();
            worker.shutdownNow();
            assertTrue(worker.awaitTermination(5, TimeUnit.SECONDS));
        }
    }
}
