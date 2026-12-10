package org.example.marine.embedded;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** One stage on a single native sequence. Only the worker mutates selected tokens. */
final class SingleRequestDecode {
    private static final Logger LOG = LoggerFactory.getLogger(SingleRequestDecode.class);
    static final String TOKEN_REPLAY = "kv_fallback_token_replay";

    record Identity(String key, String request, String stage) {}
    record Boundary(Identity identity, long checkpoint, String tokens, String metadata,
                    byte[] kv, JsonNode result) {}
    record Pause(long checkpoint, long requestedNanos, CompletableFuture<Boundary> ready,
                 CountDownLatch resume) {
        Pause(long checkpoint) {
            this(checkpoint, System.nanoTime(), new CompletableFuture<>(), new CountDownLatch(1));
        }
    }
    interface Engine {
        default boolean canStart() throws Exception { return true; }
        String start() throws Exception;
        JsonNode step() throws Exception;
        Boundary freeze(Identity id, long checkpoint, String tokens) throws Exception;
    }

    final Identity id;
    final CompletableFuture<Boundary> finished = new CompletableFuture<>();
    private volatile Pause pause;
    private volatile boolean closing;

    private String initialMeta;
    private byte[] initialKv;

    SingleRequestDecode(Identity id) { this(id, null, null); }

    SingleRequestDecode(Identity id, String initialMeta, byte[] initialKv) {
        this.id = id;
        this.initialMeta = initialMeta;
        this.initialKv = initialKv;
    }

    // Task thread owns pause publication and release. A distinct latch belongs to each barrier.
    Pause requestPause(long checkpoint) {
        Pause request = new Pause(checkpoint);
        pause = request;
        return request;
    }

    Boundary await(Pause request, long timeoutMs) throws Exception {
        // A finished stage wins even when its ordinary mailbox notification is still queued.
        return (Boundary) CompletableFuture.anyOf(request.ready(), finished).get(timeoutMs, TimeUnit.MILLISECONDS);
    }

    void release(Pause request) {
        pause = null;
        request.resume().countDown();
    }

    void stop() {
        closing = true;
        Pause request = pause;
        if (request != null) request.resume().countDown();
    }

    void run(Engine engine, ArrayNode selected, Runnable notifyMailbox) {
        boolean canFreeze = false;
        try {
            while (!closing && !engine.canStart()) {
                Pause requested = pause;
                if (requested == null) Thread.sleep(25);
                else atBoundary(engine, requested, selected, false);
            }
            if (closing) return;
            String error = engine.start();
            if (TOKEN_REPLAY.equals(error)) {
                initialMeta = null;
                initialKv = null;
                error = "";
            }
            if (!error.isEmpty()) {
                finish(selected, EmbeddedJob.JSON.createObjectNode().put("error", error));
            } else {
                while (!closing) {
                    JsonNode delta = engine.step();
                    acceptRestoredPrefix(selected, delta);
                    JsonNode emitted = delta.required("tokens");
                    if (!emitted.isArray()) throw new IllegalStateException("Expected generated token array for " + id);
                    if (!emitted.isEmpty()) {
                        emitted.forEach(selected::add);
                        canFreeze = true;
                        initialMeta = null;
                        initialKv = null;
                    } else {
                        canFreeze = prefillBoundaryReady(delta, canFreeze);
                    }
                    if (delta.required("done").asBoolean()) {
                        finish(selected, delta);
                        break;
                    }
                    Pause requested = pause;
                    if (requested != null) atBoundary(engine, requested, selected, canFreeze);
                }
            }
        } catch (Throwable e) {
            finished.completeExceptionally(e);
        }
        if (!closing) notifyMailbox.run();
    }

    private void finish(ArrayNode selected, JsonNode result) {
        var delta = ((com.fasterxml.jackson.databind.node.ObjectNode) result).put("inferencePid", ProcessHandle.current().pid());
        finished.complete(new Boundary(id, -1, selected.toString(), null, null, delta));
    }

    static void acceptRestoredPrefix(ArrayNode selected, JsonNode delta) {
        JsonNode restored = delta.get("restoredSelected");
        if (restored == null) return;
        if (!selected.isEmpty() || !restored.isArray())
            throw new IllegalStateException("Unexpected independent Qwen token prefix");
        for (var token : restored) {
            if (!token.isIntegralNumber() || !token.canConvertToInt() || token.intValue() < 0)
                throw new IllegalStateException("Invalid independent Qwen token ID");
            selected.add(token);
        }
    }

    // A positive prefillEnd describes completed, resident prompt KV. A zero
    // explicitly withdraws that boundary after preemption.
    static boolean prefillBoundaryReady(JsonNode delta, boolean previous) {
        JsonNode end = delta.get("prefillEnd");
        if (end == null) return previous;
        if (!end.isIntegralNumber() || !end.canConvertToInt() || end.intValue() < 0)
            throw new IllegalStateException("Invalid prefillEnd in Qwen step");
        return end.intValue() > 0;
    }

    private void atBoundary(Engine engine, Pause request, ArrayNode selected, boolean canFreeze) throws InterruptedException {
        long started = System.nanoTime();
        try {
            String tokens = selected.toString();
            Boundary snapshot = canFreeze ? engine.freeze(id, request.checkpoint(), tokens)
                    : new Boundary(id, request.checkpoint(), tokens, initialMeta, initialKv, null);
            LOG.info("qwen_pause_ready stage={} checkpoint={} tokens={} wait_boundary_ms={} freeze_ms={}",
                    id.stage(), request.checkpoint(), selected.size(),
                    TimeUnit.NANOSECONDS.toMillis(started - request.requestedNanos()),
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started));
            request.ready().complete(snapshot);
        } catch (Exception e) {
            request.ready().completeExceptionally(e);
        }
        request.resume().await();
    }
}
