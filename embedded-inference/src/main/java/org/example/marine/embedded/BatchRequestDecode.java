package org.example.marine.embedded;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.ArrayList;
import java.util.ArrayDeque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.example.marine.embedded.SingleRequestDecode.Boundary;
import org.example.marine.embedded.SingleRequestDecode.Identity;

/** Owns the native batch session on its existing inference thread. Admissions and
 * checkpoint commands are consumed between native calls; Flink state stays on the task thread. */
final class BatchRequestDecode {
    interface Engine {
        String start(String request, String prefix, byte[] kv, String meta) throws Exception;
        JsonNode step() throws Exception;
        Boundary freeze(Identity id, long checkpoint, String prefix) throws Exception;
        default List<Boundary> freezeAll(List<Stage> stages, long checkpoint) throws Exception {
            var results = new ArrayList<Boundary>(stages.size());
            for (Stage stage : stages)
                results.add(freeze(stage.id, checkpoint, stage.selected.toString()));
            return results;
        }
        default boolean managesCopyReferences() { return false; }
        default void maintain() throws Exception {}
        default boolean canStart(String request, String prefix) throws Exception { return true; }
    }
    private interface Command { void run() throws Exception; }
    private record Admission(Stage slot, String request, String prefix) {}

    static final class Stage {
        final Identity id;
        // Only the inference thread mutates these fields. The task receives immutable boundaries.
        final ArrayNode selected;
        String initialMeta;
        byte[] initialKv;
        boolean canFreeze;
        Boundary completed;

        Stage(Identity id, ArrayNode selected, String meta, byte[] kv) {
            this.id = id;
            this.selected = selected;
            this.initialMeta = meta;
            this.initialKv = kv;
        }
    }

    private final Engine engine;
    private final Consumer<Boundary> deliver;
    private final Consumer<Throwable> fail;
    private final LinkedBlockingQueue<Command> commands = new LinkedBlockingQueue<>();
    private final LinkedHashMap<String,Stage> running = new LinkedHashMap<>();
    private final ArrayDeque<Admission> waiting = new ArrayDeque<>();
    private final CompletableFuture<Void> stopped = new CompletableFuture<>();
    private volatile boolean closing;

    BatchRequestDecode(Engine engine, Consumer<Boundary> deliver, Consumer<Throwable> fail) {
        this.engine = engine;
        this.deliver = deliver;
        this.fail = fail;
    }

    void submit(Stage slot, String request, JsonNode pendingResult) {
        commands.add(() -> {
            if (pendingResult != null) {
                finish(slot, pendingResult);
                return;
            }
            waiting.addLast(new Admission(slot, request, slot.selected.toString()));
            admit();
        });
    }

    private void admit() throws Exception {
        while (!waiting.isEmpty()) {
            var next = waiting.getFirst();
            if (!engine.canStart(next.request(), next.prefix())) return;
            waiting.removeFirst();
            Stage slot = next.slot();
            String error = engine.start(next.request(), next.prefix(), slot.initialKv, slot.initialMeta);
            if (SingleRequestDecode.TOKEN_REPLAY.equals(error)) {
                slot.initialMeta = null;
                slot.initialKv = null;
            } else if (!error.isEmpty()) {
                finish(slot, EmbeddedJob.JSON.createObjectNode().put("error", error));
                continue;
            }
            if (running.putIfAbsent(slot.id.key(), slot) != null)
                throw new IllegalStateException("Duplicate native sequence " + slot.id);
        }
    }

    void run() {
        try {
            while (!closing) {
                // Completing the only running sequence may unblock an exclusive image
                // admission even if no more mailbox commands or input ever arrive.
                if (running.isEmpty() && !waiting.isEmpty()) admit();
                Command command;
                if (!running.isEmpty()) command = commands.poll();
                else if (engine.managesCopyReferences()) command = commands.poll(25, TimeUnit.MILLISECONDS);
                else command = commands.take();
                if (command != null) {
                    command.run();
                } else {
                    if (running.isEmpty()) engine.maintain();
                    if (!waiting.isEmpty()) admit();
                    if (!running.isEmpty()) advance();
                }
            }
            stopped.complete(null);
        } catch (Throwable error) {
            stopped.completeExceptionally(error);
            if (!closing) fail.accept(error);
        }
    }

    private void advance() throws Exception {
        JsonNode changes = engine.step();
        if (!changes.isObject() || changes.size() != running.size()) {
            throw new IllegalStateException("Native batch returned an unexpected set of sequences");
        }
        var stages = running.entrySet().iterator();
        while (stages.hasNext()) {
            var entry = stages.next();
            Stage slot = entry.getValue();
            JsonNode delta = changes.required(entry.getKey());
            // The original one-stage observation format returns an empty phase ID.
            String returnedStage = delta.path("phaseRequestId").asText("");
            if ((!returnedStage.isEmpty() || !slot.id.stage().equals(slot.id.request()))
                    && !slot.id.stage().equals(returnedStage)) {
                throw new IllegalStateException("Mismatched phase result for " + slot.id);
            }
            SingleRequestDecode.acceptRestoredPrefix(slot.selected, delta);
            JsonNode emitted = delta.required("tokens");
            if (!emitted.isArray()) throw new IllegalStateException("Expected generated token array for " + slot.id);
            if (!emitted.isEmpty()) {
                emitted.forEach(slot.selected::add);
                slot.canFreeze = true;
                slot.initialMeta = null;
                slot.initialKv = null;
            } else {
                slot.canFreeze = SingleRequestDecode.prefillBoundaryReady(delta, slot.canFreeze);
            }
            if (delta.required("done").asBoolean()) {
                stages.remove();
                finish(slot, ((ObjectNode) delta).put("inferencePid", ProcessHandle.current().pid()));
            }
        }
    }

    private void finish(Stage slot, JsonNode result) {
        slot.completed = new Boundary(slot.id, -1, slot.selected.toString(), null, null, result);
        deliver.accept(slot.completed);
    }

    List<Boundary> snapshot(List<Stage> slots, long checkpoint, long timeoutMs) throws Exception {
        var ready = new CompletableFuture<List<Boundary>>();
        commands.add(() -> {
            try {
                var boundaries = new LinkedHashMap<Identity,Boundary>();
                var live = new ArrayList<Stage>();
                for (Stage slot : slots) {
                    String tokens = slot.selected.toString();
                    if (slot.completed != null) boundaries.put(slot.id,slot.completed);
                    else if (!slot.canFreeze) {
                        // A queued admission may not have prefilled yet. Its original
                        // input/prefix and optional restored baseline are already sufficient.
                        boundaries.put(slot.id,new Boundary(slot.id, checkpoint, tokens, slot.initialMeta, slot.initialKv, null));
                    } else live.add(slot);
                }
                for (Boundary frozen : engine.freezeAll(live, checkpoint)) {
                    if (boundaries.put(frozen.identity(), frozen) != null)
                        throw new IllegalStateException("Duplicate snapshot member " + frozen.identity());
                }
                var ordered = new ArrayList<Boundary>(slots.size());
                for (Stage slot : slots) ordered.add(java.util.Objects.requireNonNull(boundaries.get(slot.id)));
                ready.complete(ordered);
            } catch (Exception e) {
                ready.completeExceptionally(e);
            }
        });
        // A worker failure during a native step must wake a task already waiting here.
        CompletableFuture.anyOf(ready, stopped).get(timeoutMs, TimeUnit.MILLISECONDS);
        if (!ready.isDone()) throw new IllegalStateException("Qwen batch worker stopped during checkpoint");
        return ready.get();
    }

    void stop() {
        closing = true;
        commands.offer(() -> {});
    }
}
