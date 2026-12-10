package org.example.marine.embedded;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class MixedAdmissionTest {
    @Test void vllmAndTaskUsePositiveIntegerCapacity() throws Exception {
        var c = EmbeddedJob.JSON.createObjectNode().put("inferenceBackend","vllm");
        assertEquals(1, EmbeddedJob.batchSlots(c));
        for (int n : List.of(1, 2, 11, 25)) {
            c.put("batchSlots", n);
            assertEquals(n, EmbeddedJob.batchSlots(c));
        }
        for (String invalid : List.of("0", "-2", "2.1", "\"3\"", "true", "null", "2147483648")) {
            c.set("batchSlots", EmbeddedJob.JSON.readTree(invalid));
            assertThrows(IllegalArgumentException.class, () -> EmbeddedJob.batchSlots(c));
        }
        c.remove("batchSlots");
        c.put("inferenceBackend", "llama.cpp");
        assertEquals(2, EmbeddedJob.batchSlots(c));
    }

    @Test void visualRequestJoinsDuringDecodeAndFreedSlotIsReused() throws Exception {
        var firstStep = new CountDownLatch(1);
        var allowStep = new CountDownLatch(1);
        var complete = new CountDownLatch(3);
        var batches = new ArrayList<List<String>>();
        var results = new LinkedHashMap<String,String>();
        var error = new AtomicReference<Throwable>();
        var engine = new BatchRequestDecode.Engine() {
            final LinkedHashMap<String,Integer> active = new LinkedHashMap<>();
            public boolean canStart(String raw, String prefix) { return active.size() < 2; }
            public String start(String raw, String prefix, byte[] kv, String meta) throws Exception {
                JsonNode req = EmbeddedJob.JSON.readTree(raw);
                String key = req.required("requestId").textValue();
                assertEquals(key, req.required("imageJpegs").get(0).textValue());
                assertEquals(key.equals("B") ? "saved-B" : null, meta);
                assertEquals(key.equals("B") ? "[21]" : "[]", prefix);
                active.put(key,0);
                return "";
            }
            public JsonNode step() throws Exception {
                batches.add(List.copyOf(active.keySet()));
                if (batches.size() == 1) {
                    firstStep.countDown();
                    assertTrue(allowStep.await(5,TimeUnit.SECONDS));
                }
                var output = EmbeddedJob.JSON.createObjectNode();
                var seqs = active.entrySet().iterator();
                while (seqs.hasNext()) {
                    var seq = seqs.next();
                    String id = seq.getKey();
                    int step = seq.getValue() + 1;
                    seq.setValue(step);
                    boolean done = id.equals("C") || step == 2;
                    var delta = output.putObject(id).put("phaseRequestId",id).put("done",done);
                    delta.putArray("tokens").add(id.charAt(0) * 10 + step);
                    if (done) seqs.remove();
                }
                return output;
            }
            public SingleRequestDecode.Boundary freeze(SingleRequestDecode.Identity id,long cp,String prefix) {
                throw new AssertionError("Unexpected barrier");
            }
        };
        var ref = new AtomicReference<BatchRequestDecode>();
        var batch = new BatchRequestDecode(engine, boundary -> {
            results.put(boundary.identity().key(), boundary.tokens());
            if (boundary.identity().key().equals("A")) submitVisual(ref.get(),"C",false);
            complete.countDown();
        }, error::set);
        ref.set(batch);
        var thread = new Thread(batch::run);
        submitVisual(batch,"A",false);
        thread.start();
        try {
            assertTrue(firstStep.await(5,TimeUnit.SECONDS));
            submitVisual(batch,"B",true);
            allowStep.countDown();
            assertTrue(complete.await(5,TimeUnit.SECONDS), () -> String.valueOf(error.get()));
            assertNull(error.get());
            assertEquals(List.of(List.of("A"),List.of("A","B"),List.of("B","C")), batches);
            assertEquals(java.util.Map.of("A","[651,652]","B","[21,661,662]","C","[671]"), results);
        } finally {
            allowStep.countDown();
            batch.stop();
            thread.join(5000);
        }
    }

    private static void submitVisual(BatchRequestDecode batch, String key, boolean recovered) {
        var request = EmbeddedJob.JSON.createObjectNode().put("requestId", key);
        request.putArray("imageJpegs").add(key);
        var prefix = EmbeddedJob.JSON.createArrayNode();
        if (recovered) prefix.add(21);
        var identity = new SingleRequestDecode.Identity(key,key,key);
        batch.submit(new BatchRequestDecode.Stage(identity,prefix,recovered ? "saved-B" : null,null),
                request.toString(),null);
    }

    @Test void batchBarrierKeepsEachVisualBoundaryAndWaitingInputSeparate() throws Exception {
        var advanced = new CountDownLatch(1);
        var error = new AtomicReference<Throwable>();
        var slots = new ArrayList<BatchRequestDecode.Stage>();
        var batch = new BatchRequestDecode(new BatchRequestDecode.Engine() {
            boolean first = true;
            public boolean canStart(String raw, String prefix) { return !raw.equals("queued"); }
            public String start(String raw, String prefix, byte[] bytes, String meta) { return ""; }
            public JsonNode step() {
                var delta = EmbeddedJob.JSON.createObjectNode();
                var decode = delta.putObject("decode").put("done",false).putArray("tokens");
                if (first) decode.add(151);
                first = false;
                delta.putObject("prefill").put("done",false).put("prefillEnd",2048).putArray("tokens");
                advanced.countDown();
                return delta;
            }
            public SingleRequestDecode.Boundary freeze(SingleRequestDecode.Identity id,long cp,String prefix) {
                return new SingleRequestDecode.Boundary(id,cp,prefix,"saved-" + id.key(),null,null);
            }
        }, finished -> fail("Unexpected completion"),error::set);
        for (String key : List.of("decode","prefill","queued")) {
            var id = new SingleRequestDecode.Identity(key,key,key);
            var slot = new BatchRequestDecode.Stage(id,EmbeddedJob.JSON.createArrayNode(),null,null);
            slots.add(slot);
            batch.submit(slot,key,null);
        }
        var worker = new Thread(batch::run);
        worker.start();
        try {
            assertTrue(advanced.await(5,TimeUnit.SECONDS));
            var snapshot = batch.snapshot(List.of(slots.get(1),slots.get(2),slots.get(0)),10,5000);
            assertEquals(List.of("prefill","queued","decode"),snapshot.stream().map(b -> b.identity().key()).toList());
            assertEquals(List.of("[]","[]","[151]"),snapshot.stream().map(b -> b.tokens()).toList());
            assertEquals("saved-prefill",snapshot.get(0).metadata());
            assertNull(snapshot.get(1).metadata());
            assertEquals("saved-decode",snapshot.get(2).metadata());
            assertNull(error.get());
        } finally {
            batch.stop();
            worker.join(5000);
        }
    }

    @Test void parkedVisualRunsAfterTextDrainsWithoutAnotherInputOrCheckpoint() throws Exception {
        var starts = new ArrayList<String>();
        var completed = new CountDownLatch(3);
        var error = new AtomicReference<Throwable>();
        var engine = new BatchRequestDecode.Engine() {
            String live;
            public boolean canStart(String work, String prefix) { return live == null; }
            public String start(String work, String prefix, byte[] kv, String metadata) {
                live = work;
                starts.add(work);
                return "";
            }
            public JsonNode step() {
                var changes = EmbeddedJob.JSON.createObjectNode();
                var row = changes.putObject(live).put("done",true);
                row.putArray("tokens").add(7);
                live = null;
                return changes;
            }
            public SingleRequestDecode.Boundary freeze(SingleRequestDecode.Identity id, long cp, String prefix) {
                throw new AssertionError("Unexpected checkpoint");
            }
        };
        var batch = new BatchRequestDecode(engine, boundary -> completed.countDown(), error::set);
        // The command queue is primed so REVIEW parks behind the active first REPORT.
        for (String key : List.of("REPORT-1", "REVIEW", "REPORT-2")) {
            var id = new SingleRequestDecode.Identity(key,key,key);
            batch.submit(new BatchRequestDecode.Stage(id, EmbeddedJob.JSON.createArrayNode(), null, null),key,null);
        }
        var worker = new Thread(batch::run);
        worker.start();
        try {
            assertTrue(completed.await(5, TimeUnit.SECONDS));
            assertNull(error.get());
            assertEquals(List.of("REPORT-1","REVIEW","REPORT-2"),starts);
        } finally {
            batch.stop();
            worker.join(5000);
        }
    }
}
