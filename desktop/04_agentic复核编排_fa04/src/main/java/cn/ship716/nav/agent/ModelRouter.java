package cn.ship716.nav.agent;



import com.fasterxml.jackson.databind.DeserializationFeature;

import com.fasterxml.jackson.databind.JsonNode;

import org.apache.flink.agents.api.chat.messages.*;

import org.apache.flink.agents.api.chat.model.BaseChatModelSetup;

import org.apache.flink.agents.api.configuration.ConfigOption;

import org.apache.flink.agents.api.context.MemoryObject;

import org.apache.flink.agents.api.context.RunnerContext;

import org.apache.flink.agents.api.resource.ResourceType;

import org.apache.flink.agents.api.tools.*;

import org.apache.flink.agents.plan.tools.FunctionTool;



import java.net.http.HttpTimeoutException;

import java.util.*;

import java.util.concurrent.*;




final class ModelRouter {

    static final String SEVEN = "qwen2.5:7b", FOURTEEN = "qwen2.5:14b";

    private static final int MAX_ROUNDS = 4;

    private static final String FINAL_PROMPT = "Tool use is finished. Based only on the evidence already collected, "

            + "output the final decision now as one strict JSON object with the four required fields. "

            + "Do not call any tool or add Markdown or commentary.";

    // Bound outstanding synchronous SDK calls even if a transport ignores interruption.

    private static final ExecutorService REQUESTS = new ThreadPoolExecutor(0, 32, 30, TimeUnit.SECONDS,

            new SynchronousQueue<>(), task -> {

                var thread = new Thread(task, "navigation-review-chat");

                thread.setDaemon(true);

                return thread;

            });



    record Advice(String decision, String candidate, double confidence, String reason, List<String> evidenceRefs) {
        Advice(String decision, String candidate, double confidence, String reason) {
            this(decision, candidate, confidence, reason, List.of());
        }
    }

    record Call(String model, long latency, String error) {}

    record Result(Advice advice, List<Call> calls, String error) {}



    static Result review(RunnerContext ctx, boolean configured, JsonNode summary, Set<String> candidates,

                         boolean relink, long deadline, Map<String, Tool> scoped, String fallback, ReviewRecord record) {

        return review(ctx, name -> (BaseChatModelSetup) ctx.getResource(name, ResourceType.CHAT_MODEL),
                configured, summary, candidates, relink, deadline, scoped, fallback, record);
    }

    static Result review(RunnerContext ctx, ModelLookup models, boolean configured,
                         JsonNode summary, Set<String> candidates, boolean relink, long deadline,
                         Map<String, Tool> scoped, String fallback, ReviewRecord record) {
        return route(configured, summary, candidates, relink, deadline, chat(models, List.copyOf(scoped.values())),
                call -> execute(ctx, scoped, fallback, record, call));
    }

    static Result review(RunnerContext ctx, boolean configured, StructuredReviewModelClient.Request request,
                         long deadline) {
        return review(name -> (BaseChatModelSetup) ctx.getResource(name, ResourceType.CHAT_MODEL), configured, request, deadline);
    }

    static Result review(ModelLookup models, boolean configured, StructuredReviewModelClient.Request request, long deadline) {
        return route(configured, request, deadline, chat(models, List.of()));
    }

    static Result route(boolean configured, StructuredReviewModelClient.Request request, long deadline, Chat chat) {
        return route(configured, NavigationReviewAgent.JSON.valueToTree(request), deadline, chat,
                null, StructuredReviewModelClient.STRUCTURED_PROMPT, text -> {
                    var decision = StructuredReviewModelClient.parse(text, request);
                    return new Advice(decision.decision(), decision.canonicalTrackId(), decision.confidence(),
                            decision.reason(), decision.citedEvidence());
                });
    }

    @FunctionalInterface
    interface ModelLookup { BaseChatModelSetup get(String name) throws Exception; }

    private static Chat chat(ModelLookup models, List<Tool> tools) {
        return (name, messages, limit, allowTools) -> {
            var setup = models.get(name);

            long remaining = limit - System.nanoTime();

            if (remaining <= 0) throw new HttpTimeoutException("Model request budget exhausted");

            var pending = REQUESTS.submit(() -> setup.chat(messages, allowTools ? tools : List.of(), Map.of(), null).getMessage());

            try {

                return pending.get(Math.max(1, limit - System.nanoTime()), TimeUnit.NANOSECONDS);

            } catch (TimeoutException ex) {

                throw new HttpTimeoutException("Model request budget exhausted");

            } catch (ExecutionException ex) {

                if (ex.getCause() instanceof Exception cause) throw cause;

                throw ex;

            } finally {

                if (!pending.isDone()) pending.cancel(true);

            }

        };

    }



    @FunctionalInterface interface Chat {

        ChatMessage request(String name, List<ChatMessage> messages, long deadline, boolean allowTools) throws Exception;

    }

    @FunctionalInterface interface Execute { ToolResultBlock call(ToolCallBlock call) throws Exception; }



    static Result route(boolean configured, JsonNode summary, Set<String> candidates, boolean relink,

                        long deadline, Chat chat, Execute execute) {

        String prompt = "Use the available tools to verify evidence. Then return only JSON with decision ("
                + (relink ? "RELINK, PENDING or ABSTAIN" : "NOTE, PENDING or ABSTAIN")
                + "), candidate_track_id (listed ID for RELINK, otherwise null), confidence (0 to 1), and reason (brief text). "
                + "ABSTAIN if evidence does not support a change.";
        return route(configured, summary, deadline, chat, execute, prompt, text -> parse(text, candidates, relink));
    }

    @FunctionalInterface private interface Parse { Advice read(String text) throws Exception; }

    private static Result route(boolean configured, JsonNode summary, long deadline, Chat chat, Execute execute,
                                String prompt, Parse parse) {
        var calls = new ArrayList<Call>();
        if (!configured) return new Result(null, calls, "llm_disabled");
        var messages = new ArrayList<>(List.of(ChatMessage.system(prompt), ChatMessage.user(summary.toString())));
        boolean primary = true, finalOnly = false;

        try {

            for (int round = 0; round < MAX_ROUNDS; round++) {

                long now = System.nanoTime();

                if (now >= deadline) throw new HttpTimeoutException("Review budget exhausted");

                boolean lastRequest = round + 1 == MAX_ROUNDS;

                boolean allowTools = execute != null && !lastRequest && !finalOnly;

                var request = new ArrayList<>(messages);

                if (!allowTools && execute != null) request.add(ChatMessage.user(FINAL_PROMPT));

                // Reserve time for a fallback (possibly tool + summary), or for the 7B summary.

                long remaining = deadline - now;

                long reserve = !lastRequest && (primary || allowTools) ? remaining / 3 : 0;

                long limit = deadline - reserve;

                String model = primary ? FOURTEEN : SEVEN;

                String error = null;

                ChatMessage message;

                try {

                    message = chat.request(primary ? "reviewChatModel14b" : "reviewChatModel7b",

                            List.copyOf(request), limit, allowTools);

                    if (System.nanoTime() >= limit) throw new HttpTimeoutException("Model request budget exhausted");

                    if (message.getToolCalls().isEmpty()) {

                        return new Result(parse.read(message.getText()), calls, null);

                    }

                    if (!allowTools) {

                        error = "tool_round_limit";

                        return new Result(null, calls, error);

                    }

                } catch (Exception ex) {

                    error = ex.getClass().getSimpleName();

                    if (ex instanceof InterruptedException || lastRequest || System.nanoTime() >= deadline) throw ex;

                    if (primary) primary = false;

                    else if (allowTools && ex instanceof HttpTimeoutException) finalOnly = true;

                    else throw ex;

                    continue;

                } finally {

                    calls.add(new Call(model,

                            TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - now), error));

                }

                messages.add(message);

                // Preserve the assistant turn and pair each call ID with exactly one tool receipt.

                for (var call : message.getToolCalls()) {

                    if (System.nanoTime() >= deadline) throw new HttpTimeoutException("Review budget exhausted");

                    messages.add(ChatMessage.tool(execute.call(call)));

                }

            }

            return new Result(null, calls, "tool_round_limit");

        } catch (Exception ex) {

            if (ex instanceof InterruptedException) Thread.currentThread().interrupt();

            return new Result(null, calls, ex.getClass().getSimpleName());

        }

    }



    private static ToolResultBlock execute(RunnerContext ctx, Map<String, Tool> scoped, String fallback,

                                           ReviewRecord record, ToolCallBlock call) throws InterruptedException {

        var tool = scoped.get(call.getName());

        if (tool == null) return result(call, "tool_not_available_for_event", true);

        long started = System.nanoTime();
        try {

            var args = new HashMap<String, Object>();

            if (call.getInput() != null) args.putAll(call.getInput());

            // Review tool declarations expose only optional string arguments; omit JSON nulls for SDK defaults.

            args.values().removeIf(Objects::isNull);

            if (tool instanceof FunctionTool function) {

                args.keySet().removeAll(function.getInjectedArgs().keySet());

                if (args.values().stream().anyMatch(value -> !(value instanceof String))) {

                    return result(call, "invalid_tool_arguments: expected strings", true);

                }

                for (var entry : function.getInjectedArgs().entrySet()) {

                    args.put(entry.getKey(), inject(ctx, entry.getValue(), fallback));

                }

            }

            var parameters = new ToolParameters(args);

            record.tools.add(call.getName());

            var response = tool.call(parameters);

            if (Thread.currentThread().isInterrupted()) throw new InterruptedException("Tool execution interrupted");

            return result(call, response.isError() ? response.getError() : response.getText(), response.isError());

        } catch (InterruptedException ex) {

            throw ex;

        } catch (Exception ex) {

            return result(call, ex.getClass().getSimpleName(), true);
        } finally {
            record.addToolLatency(call.getName(), started);

        }

    }



    private static ToolResultBlock result(ToolCallBlock call, String text, boolean error) {

        return new ToolResultBlock(call.getCallId(), List.of(new TextBlock(text)), error);

    }



    private static Object inject(RunnerContext ctx, ToolParameterInjection injection, String fallback) throws Exception {

        String key = injection.getKey();

        if (ctx == null && injection.getSource() == ToolParameterSource.SENSORY_MEMORY
                && NavigationReviewAgent.REVIEW_CONTEXT.equals(key)) return fallback;
        Object value;

        switch (injection.getSource()) {

            case CONFIG -> value = ctx.getConfig().get(new ConfigOption<>(key, Object.class, null));

            case SHORT_TERM_MEMORY -> value = memoryValue(ctx.getShortTermMemory(), key);

            case SENSORY_MEMORY -> {
                boolean reviewContext = NavigationReviewAgent.REVIEW_CONTEXT.equals(key);
                try {
                    value = memoryValue(ctx.getSensoryMemory(), key);
                } catch (Exception ex) {
                    if (!reviewContext || ex instanceof InterruptedException) throw ex;
                    value = null;
                }
                if (value == null && reviewContext) value = fallback;
            }

            default -> throw new IllegalArgumentException("Unsupported injection source");

        }

        if (value == null) throw new IllegalArgumentException("Missing injected tool parameter: " + key);

        return value;

    }



    private static Object memoryValue(MemoryObject memory, String key) throws Exception {

        if (memory == null || !memory.isExist(key)) return null;

        var entry = memory.get(key);

        return entry == null || entry.isNestedObject() ? null : entry.getValue();

    }



    static Advice parse(String text, Set<String> candidates, boolean relink) throws Exception {

        if (text == null || text.isBlank()) throw new IllegalArgumentException("Empty review response");

        // Ignore prose and Markdown around the object, not extra JSON objects or invalid fields inside it.

        int start = text.indexOf('{'), end = text.lastIndexOf('}');

        if (start >= 0 && end > start) {

            String before = text.substring(0, start).strip(), after = text.substring(end + 1).strip();

            // Do not reinterpret arrays as a top-level review object.

            if (!before.endsWith("[") && !after.startsWith("]")) text = text.substring(start, end + 1);

        }

        JsonNode row = NavigationReviewAgent.JSON.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)

                .with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY).readTree(text);

        if (row == null || !row.isObject()) throw new IllegalArgumentException("Invalid review JSON");

        String decision = row.path("decision").asText();

        var candidate = row.path("candidate_track_id");

        var confidence = row.path("confidence");

        var reason = row.path("reason");

        double score = confidence.asDouble(Double.NaN);

        if (!row.path("decision").isTextual() || row.size() != 4 || !confidence.isNumber() || !(score >= 0 && score <= 1)

                || !reason.isTextual() || reason.asText().isBlank() || reason.asText().length() > 700

                || !("RELINK".equals(decision) && relink && candidate.isTextual() && candidates.contains(candidate.asText())

                     || ("ABSTAIN".equals(decision) || "PENDING".equals(decision) || (!relink && "NOTE".equals(decision))) && candidate.isNull())) {

            throw new IllegalArgumentException("Invalid review JSON");

        }

        return new Advice(decision, candidate.isNull() ? null : candidate.asText(), score, reason.asText());

    }

}

