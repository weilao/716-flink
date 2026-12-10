package cn.ship716.nav.cluster;



import com.fasterxml.jackson.databind.JsonNode;

import com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.kafka.clients.admin.Admin;

import org.apache.kafka.clients.admin.RecordsToDelete;

import org.apache.kafka.clients.consumer.ConsumerRecord;

import org.apache.kafka.clients.consumer.KafkaConsumer;

import org.apache.kafka.common.TopicPartition;

import org.apache.kafka.common.errors.TimeoutException;

import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;



import java.io.*;

import java.nio.charset.StandardCharsets;

import java.nio.file.*;

import java.time.Duration;

import java.util.*;

import java.util.concurrent.CompletableFuture;

import java.util.concurrent.TimeUnit;



import static cn.ship716.nav.cluster.KafkaSupport.*;



/** Exports a fixed Kafka offset snapshot into the Stage 2 evaluator's journal layout. */

public final class KafkaSinkExporter {

    private static final List<String> JOURNALS = List.of("fast", "slow", "tracks", "anomalies", "fa_reviews", "receipts");



    public static void main(String[] args) throws Exception {

        var options = options(args, "bootstrap", "scenario", "run-id", "out-dir", "include-revisions", "purge-prefix", "include-entities", "entity-topic");

        String bootstrap = options.getOrDefault("bootstrap", BOOTSTRAP);

        String run = required(options, "run-id"), scenario = options.get("scenario");

        if (!run.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")) throw new IllegalArgumentException("Unsafe run-id");

        Path directory = Path.of(required(options, "out-dir"));

        if (flag(options, "purge-prefix", false)) {

            requireArchive(directory);

            purge(bootstrap, run, scenario);

        } else {

            export(bootstrap, run, scenario, directory, flag(options, "include-revisions", false),
                    flag(options, "include-entities", options.containsKey("entity-topic"))
                            ? entityTopic(options.getOrDefault("entity-topic", ENTITY_V2)) : null);

        }

    }



    private static void requireArchive(Path directory) throws IOException {

        for (String name : List.of("fast", "slow")) {

            if (!Files.isRegularFile(directory.resolve(name + ".jsonl"))) throw new IOException("Missing archive journal " + name);

        }

        if (Files.size(directory.resolve("fast.jsonl")) + Files.size(directory.resolve("slow.jsonl")) == 0)

            throw new IOException("Archive has no fast/slow results");

    }



    private static void export(String bootstrap, String run, String scenario, Path directory, boolean revisions, String entityTopic) throws Exception {

        Files.createDirectories(directory);

        var names = new ArrayList<>(JOURNALS);

        if (revisions) names.add("revision");
        if (entityTopic != null) names.add("entities");

        Map<String, Path> temporary = new LinkedHashMap<>();

        var summary = new Summary();

        try {

            try (var outputs = new Writers(); var consumer = consumer(bootstrap)) {

                for (String name : names) {

                    var temp = Files.createTempFile(directory, name + "-", ".part");

                    temporary.put(name, temp);

                    outputs.values.put(name, Files.newBufferedWriter(temp));

                }

                var actionCount = CompletableFuture.supplyAsync(() -> actionStateRecords(bootstrap))

                        .completeOnTimeout(null, 500, TimeUnit.MILLISECONDS);

                var journals = new ExportJournals((name, runKey, payload, body) -> {

                    outputs.write(name, payload);

                    if (!"revision".equals(name)) summary.accept(name, runKey, body);

                }, revisions, entityTopic, summary.projection);
                var topics = new ArrayList<>(List.of(FAST, SLOW, REVISION));
                if (entityTopic != null) topics.add(entityTopic);
                scan(consumer, topics, record -> {

                    if (matchesRunKey(record.key(), run, scenario) && record.value() != null) journals.accept(record);

                });

                journals.finish();

                var temp = Files.createTempFile(directory, "summary-", ".part");

                temporary.put("summary", temp);

                Files.writeString(temp, summary.toJson(actionCount.join()).toPrettyString() + "\n");

            }

            for (var entry : temporary.entrySet()) Files.move(entry.getValue(), directory.resolve(entry.getKey() + (entry.getKey().equals("summary") ? ".json" : ".jsonl")),

                    StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);

            System.out.printf("Exported run %s to %s%n", run, directory.toAbsolutePath());

        } finally {

            for (Path temp : temporary.values()) Files.deleteIfExists(temp);

        }

    }



    @FunctionalInterface

    interface JournalOutput {

        void write(String name, String runKey, String payload, JsonNode body) throws IOException;

    }



    /** One offset snapshot shares identities across journals and across replayed Kafka offsets. */

    static final class ExportJournals {

        private record Identity(String journal, String runKey, List<String> fields) {}

        private record Row(String runKey, String payload, JsonNode body) {}



        private final Set<Identity> seen = new HashSet<>();

        private final Map<Identity, Boolean> reviewSlots = new HashMap<>();

        private final ReceiptIndex<Row> receipts = new ReceiptIndex<>(Comparator
                .comparingInt((Row row) -> receiptPriority(receiptBody(row.body())))
                .thenComparing(row -> "rolled_back".equals(status(receiptBody(row.body()))))
                .thenComparing(row -> !field(receiptBody(row.body()), "revisionId", "revision_id").isEmpty())
                .thenComparing(row -> receiptBody(row.body()).path("finalized").asBoolean()));
        private final String entityTopic;
        private final EntityProjection projection;

        private final JournalOutput output;

        private final boolean revisions;



        ExportJournals(JournalOutput output, boolean revisions) {
            this(output, revisions, null, new EntityProjection());
        }
        ExportJournals(JournalOutput output, boolean revisions, String entityTopic, EntityProjection projection) {
            this.output = output;
            this.revisions = revisions;
            this.entityTopic = entityTopic;
            this.projection = projection;

        }



        void accept(ConsumerRecord<String, String> record) throws IOException {

            String runKey = runKey(record.key());

            String payload = record.value();

            JsonNode body = readObject(payload);
            if (runKey == null || body == null) return;
            if (Objects.equals(entityTopic, record.topic())) {
                if (projection.accept(record.key(), body) && remember("entities", runKey, eventIdentity(body))) {
                    output.write("entities", runKey, payload, body);
                }
                return;
            }

            if (REVISION.equals(record.topic())) {

                var observation = body.path("observation");

                var review = observation.isTextual() ? readObject(observation.asText()) : observation;

                if (review != null && review.isObject()) review = microsecondFields(review);

                else review = null;

                String attempt = field(body, "attempt_id", "attemptId", "reviewId", "review_id");

                if (review != null) review(runKey, review, attempt);

                if (revisions) {

                    String command = field(body.path("command"), "command_id", "commandId");

                    if (command.isEmpty()) command = field(body, "command_id", "commandId");

                    boolean unique = attempt.isEmpty() || remember("revision", runKey, "attempt", attempt);

                    if (!command.isEmpty()) unique &= remember("revision", runKey, "command", command);

                    if (attempt.isEmpty() && command.isEmpty()) {

                        unique = remember("revision", runKey, "payload", body.toString());

                    }

                    if (unique) {

                        output.write("revision", runKey, payload, body);

                    }

                }

                return;

            }

            var header = record.headers().lastHeader("journal");

            String name = FAST.equals(record.topic()) ? "fast" : journalName(

                    header == null || header.value() == null ? null : new String(header.value(), StandardCharsets.UTF_8));

            if (!JOURNALS.contains(name)) return;

            switch (name) {

                case "fa_reviews" -> review(runKey, microsecondFields(body), "");

                case "receipts" -> {

                    var receipt = receiptBody(body);
                    String command = field(receipt, "command_id", "commandId", "review_id", "reviewId");
                    String revision = field(receipt, "revision_id", "revisionId");
                    receipts.add(runKey, command, revision, receipt.toString(), new Row(runKey, payload, body));
                }

                case "tracks" -> {

                    String clip = field(body, "clipId", "clip_id");

                    JsonNode frame = body.has("frameIndex") ? body.path("frameIndex") : body.path("frame_index");

                    boolean unique;

                    if (!clip.isEmpty() && frame.isIntegralNumber()) unique = remember(name, runKey, clip, "frame", frame.asText());

                    else {

                        String time = field(body, "event_time_us", "eventTimeUs");

                        String ref = field(body, "frameRef", "frame_ref");

                        unique = !time.isEmpty() ? remember(name, runKey, clip, "event_time_us", time)

                                : !ref.isEmpty() ? remember(name, runKey, clip, "frameRef", ref)

                                : remember(name, runKey, "body", body.toString());

                    }

                    if (unique) {
                        projection.acceptLegacyFrame(runKey, body);
                        output.write(name, runKey, payload, body);
                    }

                }

                case "fast", "slow" -> {

                    if (remember(name, runKey, eventIdentity(body))) {
                        projection.acceptLegacyTrack(runKey, body);
                        output.write(name, runKey, payload, body);
                    }

                }

                case "anomalies" -> {

                    String id = field(body, "anomaly_id", "anomalyId");

                    String time = field(body, "event_time_us", "eventTimeUs");

                    boolean unique = !id.isEmpty() ? remember(name, runKey, "id", id)

                            : time.isEmpty() ? remember(name, runKey, "payload", body.toString())

                            : remember(name, runKey, field(body, "clipId", "clip_id"), body.path("type").asText(),

                                    field(body, "targetId", "target_id"), time,

                                    field(body, "radar_sweep_time_us", "radarSweepTimeUs"),

                                    field(body, "candidateTrackId", "candidate_track_id"), body.path("detail").asText());

                    if (unique) output.write(name, runKey, payload, body);

                }

                default -> output.write(name, runKey, payload, body);

            }

        }



        void finish() throws IOException {

            for (var row : receipts.values()) output.write("receipts", row.runKey(), row.payload(), row.body());

        }



        private void review(String runKey, JsonNode body, String envelopeAttempt) throws IOException {
            if ("phase2_shadow_v1".equals(body.path("policy").asText())
                    && !body.path("authority_checked").asBoolean(body.path("authorityChecked").asBoolean())) return;

            String attempt = first(field(body, "attempt_id", "attemptId"), envelopeAttempt);

            String id = field(body, "review_id", "reviewId");

            String time = field(body, "event_time_us", "eventTimeUs");

            boolean unique;

            if (id.isEmpty()) {

                unique = attempt.isEmpty() ? remember("fa_reviews", runKey, "payload", body.toString())

                        : remember("fa_reviews", runKey, "attempt", attempt);

            } else {

                // A review can own multiple distinct attempts. Only legacy rows without an attempt use this slot.

                var slot = new Identity("fa_reviews", runKey, List.of("review_time", id, time));

                if (attempt.isEmpty()) {

                    unique = reviewSlots.putIfAbsent(slot, false) == null;

                } else {

                    boolean newAttempt = remember("fa_reviews", runKey, "attempt", attempt);

                    unique = newAttempt && !Boolean.FALSE.equals(reviewSlots.put(slot, true));

                }

            }

            if (unique) output.write("fa_reviews", runKey, body.toString(), body);

        }



        private boolean remember(String journal, String runKey, String... fields) {

            return seen.add(new Identity(journal, runKey, List.of(fields)));

        }



        private static String[] eventIdentity(JsonNode body) {

            var audit = body.path("decisionAudit");
            if (!audit.isObject()) audit = body.path("decision_audit");
            if (audit.isObject()) return new String[] {"audit", field(body, "eventTimeUs", "event_time_us"),
                    audit.toString()};
            var change = body.has("identityChange") ? body.path("identityChange") : body.path("identity_change");
            var receipt = receiptBody(body);
            String revision = field(receipt, "revisionId", "revision_id", "commandId", "command_id");
            if (change.isObject() && !revision.isEmpty()) return new String[] {"identity", revision};
            String event = field(body, "eventId", "event_id");
            if (!event.isEmpty()) return new String[] {"event", event};
            if (receipt != body && !revision.isEmpty()) return new String[] {"receipt", revision,
                    status(receipt), field(body, "canonicalEntityId", "canonical_entity_id")};
            JsonNode alert = body.path("alert"), anomaly = body.path("anomaly"), track = body.path("track");

            return new String[] { field(body, "type"), field(body, "targetId", "target_id"),

                    field(body, "clipId", "clip_id"), field(body, "event_time_us", "eventTimeUs"),

                    field(track, "clipId", "clip_id"), field(track, "canonicalTrackId", "canonical_track_id"), field(track, "revision"),

                    field(alert, "alertId", "alert_id"), field(alert, "reason"), field(alert, "level"),

                    field(alert, "version"), field(alert, "active"), field(alert, "radar_sweep_time_us", "radarSweepTimeUs"),

                    field(anomaly, "type"), field(anomaly, "detail"),
                    field(body, "canonicalEntityId", "canonical_entity_id"), field(body, "entityVersion", "entity_version"),
                    field(track, "canonicalEntityId", "canonical_entity_id"), field(track, "entityVersion", "entity_version"),
                    change.isObject() ? normalized(change).toString() : "" };

        }



        private static String field(JsonNode row, String... names) {

            for (String name : names) {

                String value = row.path(name).asText("");

                if (!value.isEmpty()) return value;

            }

            return "";

        }



        private static String first(String first, String fallback) {

            return first.isEmpty() ? fallback : first;

        }

    }



    private static JsonNode receiptBody(JsonNode body) {
        var nested = body.has("revisionReceipt") ? body.path("revisionReceipt") : body.path("revision_receipt");
        if (!nested.isObject()) return body;
        var receipt = (ObjectNode) normalized(nested);
        var envelope = normalized(body);
        for (String field : List.of("revisionId", "scope", "beforeVersions", "afterVersions", "rollbackOf", "finalized")) {
            if (!receipt.has(field) && envelope.has(field)) receipt.set(field, envelope.get(field));
        }
        return receipt;
    }

    static String journalName(String name) {

        if (name == null) return "slow";

        return switch (name) {

            case "updates" -> "slow";

            case "review", "reviews" -> "fa_reviews";

            case "receipt" -> "receipts";

            default -> name;

        };

    }



    private static Long actionStateRecords(String bootstrap) {

        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(500);

        var consumer = consumer(bootstrap);

        try {

            var partitions = consumer.partitionsFor(ACTIONS, remaining(deadline)).stream()

                    .map(info -> new TopicPartition(ACTIONS, info.partition())).toList();

            if (partitions.isEmpty()) return 0L;

            var begins = consumer.beginningOffsets(partitions, remaining(deadline));

            var ends = consumer.endOffsets(partitions, remaining(deadline));

            return partitions.stream().mapToLong(p -> ends.get(p) - begins.get(p)).sum();

        } catch (UnknownTopicOrPartitionException absent) {

            return 0L;

        } catch (TimeoutException unavailable) {

            return null;

        } finally {

            consumer.close(Duration.ZERO);

        }

    }



    private static Duration remaining(long deadline) {

        return Duration.ofNanos(Math.max(0, deadline - System.nanoTime()));

    }



    private record FrameKey(String runKey, String clip, long timeUs) {}



    static final class Summary {

        private long fast, slow, radarClear, llmInvoked;
        final EntityProjection projection = new EntityProjection();

        private final Set<FrameKey> redFrames = new HashSet<>();

        private final Set<String> trackIds = new HashSet<>(), canonicalIds = new HashSet<>();

        private final Map<String, Long> receipts = new TreeMap<>(Map.of(

                "RELINK", 0L, "ALERT_NOTE_MISSING", 0L, "SUPPLEMENT_LATE_EVIDENCE", 0L));

        private final Map<String, Long> actions = new TreeMap<>(), tools = new TreeMap<>();

        private final Map<String, Latency> models = new TreeMap<>();

        private final Latency vlm = new Latency();



        private final Map<String, Long> journalCounts = new TreeMap<>();



        void accept(String journal, String runKey, JsonNode row) {

            journalCounts.merge(journal, 1L, Long::sum);

            switch (journal) {

                case "fast" -> {

                    fast++;

                    if (row.path("alert").path("active").asBoolean()) {

                        redFrames.add(new FrameKey(runKey, row.path("track").path("clipId").asText(),

                                row.path("event_time_us").asLong()));

                    }

                    track(row.path("track"));

                }

                case "slow" -> {

                    slow++;

                    if ("radar_clear".equals(row.path("alert").path("reason").asText())) radarClear++;

                    track(row.path("track"));

                }

                case "tracks" -> row.path("tracks").forEach(observation -> track(observation.path("track")));

                case "receipts" -> {

                    row = receiptBody(row);
                    if ("applied".equals(status(row))) {

                        String op = row.path("reason").asText();

                        receipts.computeIfPresent("RELINK_TRACK".equals(op) ? "RELINK" : op, (key, count) -> count + 1);

                    }

                }

                case "reviews", "fa_reviews" -> review(row);

                default -> { }

            }

        }



        private void track(JsonNode row) {

            if (row.path("targetId").isTextual()) trackIds.add(row.path("targetId").asText());

            if (row.path("canonicalTrackId").isTextual()) canonicalIds.add(row.path("canonicalTrackId").asText());

        }



        private void review(JsonNode row) {

            if (row.path("action_name").isTextual()) actions.merge(row.path("action_name").asText(), 1L, Long::sum);

            for (var tool : row.path("tools_invoked")) if (tool.isTextual()) tools.merge(tool.asText(), 1L, Long::sum);

            if (row.path("llm_invoked").asBoolean()) {

                var calls = row.path("llm_calls");

                if (calls.isArray() && !calls.isEmpty()) {

                    for (var call : calls) model(call.path("model"), call.path("latency"));

                } else model(row.path("llm_model"), row.path("llm_latency_ms"));

            }

            if (row.path("vlm_invoked").asBoolean()) vlm.add(row.path("vlm_latency_ms"));
            if ("phase2_shadow_v1".equals(row.path("policy").asText()) && !row.path("single_flight").asBoolean()) {
                var stages = row.path("stage_elapsed_us");
                if (!row.path("llm_invoked").asBoolean() && stages.path("text_start").isIntegralNumber())
                    model(JSON.getNodeFactory().textNode("qwen2.5:14b"), elapsedMs(stages, "text_start", "text_response"));
                if (!row.path("vlm_invoked").asBoolean() && stages.path("vlm_start").isIntegralNumber())
                    vlm.add(elapsedMs(stages, "vlm_start", "vlm_response"));
            }
        }

        private static JsonNode elapsedMs(JsonNode stages, String startField, String endField) {
            var end = stages.path(endField);
            if (!end.isIntegralNumber()) return end;
            return JSON.getNodeFactory().numberNode((end.asLong() - stages.path(startField).asLong()) / 1000.0);
        }



        private void model(JsonNode model, JsonNode latency) {

            llmInvoked++;

            if (model.isTextual()) models.computeIfAbsent(model.asText(), key -> new Latency()).add(latency);

        }



        ObjectNode toJson(Long actionStateRecords) {

            var row = JSON.createObjectNode().put("fast_records", fast).put("slow_records", slow)

                    .put("red_alert_frames", redFrames.size()).put("radar_clear_count", radarClear)

                    .put("unique_track_ids", trackIds.size()).put("unique_canonical_ids", canonicalIds.size())

                    .put("llm_invoked_count", llmInvoked).put("fa04_action_state_records", actionStateRecords);

            JOURNALS.forEach(name -> row.put(name + "_records", journalCounts.getOrDefault(name, 0L)));

            var entities = projection.statistics();
            row.put("entity_records", journalCounts.getOrDefault("entities", 0L))
                    .put("confirmed_entities", entities.confirmed()).put("tentative_entities", entities.tentative())
                    .put("legacy_tracks", entities.legacy()).put("entity_aliases", entities.aliases());
            row.set("applied_receipts_by_op", JSON.valueToTree(receipts));

            row.set("actions_by_name", JSON.valueToTree(actions));

            row.set("tools_invoked_counts", JSON.valueToTree(tools));

            var llm = row.putObject("llm_by_model");

            models.forEach((name, latency) -> llm.set(name, latency.toJson()));

            row.set("vlm_invoked_count", vlm.toJson());

            return row;

        }

    }



    private static final class Latency {

        private long count, samples;

        private double totalMs;



        void add(JsonNode latency) {

            count++;

            if (latency.isNumber()) {

                samples++;

                totalMs += latency.asDouble();

            }

        }



        ObjectNode toJson() {

            var row = JSON.createObjectNode().put("count", count);

            if (samples == 0) row.putNull("avg_latency_ms");

            else row.put("avg_latency_ms", totalMs / samples);

            return row;

        }

    }



    private static void purge(String bootstrap, String run, String scenario) throws Exception {

        // DeleteRecords can advance a partition log start, but cannot remove records from its middle.

        var prefixes = new HashMap<TopicPartition, Long>();

        var blocked = new HashSet<TopicPartition>();

        var retained = new HashSet<TopicPartition>();

        try (var consumer = consumer(bootstrap)) {

            scan(consumer, List.of(IMAGE, RADAR, REVISION, FAST, SLOW), record -> {

                var partition = new TopicPartition(record.topic(), record.partition());

                if (!matchesRunKey(record.key(), run, scenario)) blocked.add(partition);

                else if (blocked.contains(partition)) retained.add(partition);

                else prefixes.put(partition, record.offset() + 1);

            });

        }

        var deletions = new HashMap<TopicPartition, RecordsToDelete>();

        prefixes.forEach((partition, end) -> deletions.put(partition, RecordsToDelete.beforeOffset(end)));

        if (!deletions.isEmpty()) {

            try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {

                admin.deleteRecords(deletions).all().get(30, TimeUnit.SECONDS);

            }

        }

        System.out.printf("Purged %d run-only partition prefixes. Retention will expire interleaved data on %s and FA action state.%n",

                deletions.size(), retained);

    }



    @FunctionalInterface private interface RecordHandler { void accept(ConsumerRecord<String, String> record) throws Exception; }



    private static void scan(KafkaConsumer<String, String> consumer, List<String> topics, RecordHandler handler) throws Exception {

        var partitions = new ArrayList<TopicPartition>();

        for (String topic : topics) {

            var infos = consumer.partitionsFor(topic, Duration.ofSeconds(15));

            if (infos.isEmpty()) throw new IOException("Missing Kafka topic " + topic);

            infos.forEach(info -> partitions.add(new TopicPartition(topic, info.partition())));

        }

        consumer.assign(partitions);

        var begin = consumer.beginningOffsets(partitions, Duration.ofSeconds(15));

        var end = consumer.endOffsets(partitions, Duration.ofSeconds(15));

        var active = new HashSet<>(partitions);

        for (var partition : partitions) {

            consumer.seek(partition, begin.get(partition));

            if (begin.get(partition) >= end.get(partition)) { active.remove(partition); consumer.pause(List.of(partition)); }

        }

        long lastProgress = System.nanoTime();

        while (!active.isEmpty()) {

            var records = consumer.poll(Duration.ofMillis(250));

            for (var record : records) {

                var partition = new TopicPartition(record.topic(), record.partition());

                if (record.offset() < end.get(partition)) handler.accept(record);

            }

            if (!records.isEmpty()) lastProgress = System.nanoTime();

            for (var iterator = active.iterator(); iterator.hasNext();) {

                var partition = iterator.next();

                if (consumer.position(partition, Duration.ofSeconds(5)) >= end.get(partition)) {

                    iterator.remove();

                    consumer.pause(List.of(partition));

                }

            }

            if (System.nanoTime() - lastProgress > TimeUnit.SECONDS.toNanos(30)) throw new IOException("Kafka snapshot stalled: " + active);

        }

    }



    private static final class Writers implements AutoCloseable {

        private final Map<String, BufferedWriter> values = new HashMap<>();

        void write(String name, String value) throws IOException {

            var writer = values.get(name);

            writer.write(value);

            writer.newLine();

        }

        @Override public void close() throws IOException {

            IOException failure = null;

            for (var writer : values.values()) try { writer.close(); } catch (IOException e) {

                if (failure == null) failure = e; else failure.addSuppressed(e);

            }

            if (failure != null) throw failure;

        }

    }

}

