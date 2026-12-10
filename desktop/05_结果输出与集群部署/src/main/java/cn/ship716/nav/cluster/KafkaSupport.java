package cn.ship716.nav.cluster;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.*;

final class KafkaSupport {
    static final ObjectMapper JSON = new ObjectMapper()
            .disable(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .enable(com.fasterxml.jackson.databind.DeserializationFeature.READ_UNKNOWN_ENUM_VALUES_AS_NULL);
    static final String IMAGE = "nav.image.v1", RADAR = "nav.radar.v1", REVISION = "nav.revision.v1";
    static final String RADAR_EVENT_OFFSET = "nav.radar.event-offset.v1";
    static final String RADAR_EVENT_FIELD = ",\"event\":";
    static final String FAST = "sink.fast.v1", SLOW = "sink.slow.v1", ACTIONS = "fa04.action-state.v1";
    static final String ENTITY_V2 = "sink.entity.v2";
    static final String BOOTSTRAP = "192.168.225.57:9092";

    private KafkaSupport() {}

    static long journalScanStart(Long runFloor, org.apache.kafka.common.TopicPartition partition,
                                 int partitionCount, long beginning, long end) {
        if (runFloor == null) return beginning;
        if (partitionCount != 1 || partition.partition() != 0 || runFloor < beginning || runFloor > end)
            throw new IllegalArgumentException("Invalid frozen run journal floor " + runFloor + " for "
                    + partition + " in [" + beginning + ", " + end + "]");
        return runFloor;
    }

    static String key(String scenario, String run) {
        if (scenario == null || run == null || scenario.isBlank() || run.isBlank()
                || scenario.contains("|") || run.contains("|")) throw new IllegalArgumentException("Invalid scenario/run key");
        return scenario + "|" + run;
    }

    static String entityPartitionKey(String scenarioId, String runId, String canonicalEntityId) {
        String prefix = key(scenarioId, runId);
        if (canonicalEntityId == null || canonicalEntityId.isBlank()) return prefix;
        if (canonicalEntityId.contains("|")) throw new IllegalArgumentException("Invalid entity key");
        return prefix + "|" + canonicalEntityId;
    }

    static boolean matchesRunKey(String recordKey, String runId, String scenarioId) {
        String prefix = runKey(recordKey);
        if (prefix == null || runId == null) return false;
        int separator = prefix.indexOf('|');
        return runId.equals(prefix.substring(separator + 1))
                && (scenarioId == null || scenarioId.equals(prefix.substring(0, separator)));
    }

    static String runKey(String recordKey) {
        if (recordKey == null) return null;
        String[] ids = recordKey.split("\\|", -1);
        if (ids.length < 2 || ids.length > 3 || Arrays.stream(ids).anyMatch(String::isBlank)) return null;
        return ids[0] + "|" + ids[1];
    }

    static String entityTopic(String topic) {
        if (topic == null || !topic.matches("[A-Za-z0-9._-]{1,249}") || topic.equals(".") || topic.equals("..")
                || Set.of(IMAGE, RADAR, REVISION, FAST, SLOW, ACTIONS).contains(topic))
            throw new IllegalArgumentException("Invalid isolated entity topic: " + topic);
        return topic;
    }

    static JsonNode readObject(String payload) {
        if (payload == null) return null;
        try {
            var node = JSON.readTree(payload);
            return node != null && node.isObject() ? node : null;
        } catch (com.fasterxml.jackson.core.JsonProcessingException invalidRecord) {
            return null;
        }
    }

    static <T> T decode(JsonNode node, Class<T> type) throws com.fasterxml.jackson.core.JsonProcessingException {
        return JSON.treeToValue(normalized(node), type);
    }

    // The keys in version maps and opaque payloads are business data, not schema fields.
    static JsonNode normalized(JsonNode node) {
        if (node.isArray()) {
            var result = JSON.createArrayNode();
            node.forEach(value -> result.add(normalized(value)));
            return result;
        }
        if (!node.isObject()) return node;
        var result = JSON.createObjectNode();
        node.fields().forEachRemaining(entry -> {
            String name = camel(entry.getKey());
            if (!entry.getKey().equals(name) && node.has(name)) return;
            var value = entry.getValue();
            result.set(name, switch (name) {
                case "beforeVersions", "afterVersions", "expectedEntityVersions", "readVersions", "writeVersions",
                        "observedVersions", "committedVersions", "payload", "aliases", "membersByEntity" -> value.deepCopy();
                default -> normalized(value);
            });
        });
        if (result.has("schemaVersion") && result.get("schemaVersion").isNull()) result.put("schemaVersion", 1);
        if (result.has("entityVersion") && result.get("entityVersion").isNull()) result.put("entityVersion", 0);
        return result;
    }

    private static final java.util.regex.Pattern CAMEL_WORD = java.util.regex.Pattern.compile("_([a-z])");

    private static String camel(String field) {
        if (field.indexOf('_') < 0) return field;
        return CAMEL_WORD.matcher(field).replaceAll(match -> match.group(1).toUpperCase(Locale.ROOT));
    }

    static int schemaVersion(JsonNode node) { return node.path("schemaVersion").asInt(1); }
    static long entityVersion(JsonNode node) { return node.path("entityVersion").asLong(0); }

    static String status(JsonNode node) {
        return node.path("status").asText("").trim().toLowerCase(Locale.ROOT);
    }

    static int receiptPriority(JsonNode node) {
        return switch (status(node)) {
            case "rolled_back", "applied", "rejected", "expired" -> 2;
            case "waiting" -> 1;
            case "duplicate" -> 0;
            default -> -1;
        };
    }
    /** Coalesces legacy command IDs and versioned revision IDs, including late linking rows. */
    static final class ReceiptIndex<T> {
        private record Alias(String run, String kind, String id) {}
        private final Map<Alias, Long> aliases = new HashMap<>();
        private final Map<Long, Set<Alias>> groups = new HashMap<>();
        private final NavigableMap<Long, T> rows = new TreeMap<>();
        private final Comparator<T> preference;
        private long sequence;

        ReceiptIndex(Comparator<T> preference) { this.preference = preference; }

        void add(String run, String command, String revision, String fallback, T row) {
            var ids = new HashSet<Alias>();
            if (command != null && !command.isBlank()) ids.add(new Alias(run, "command", command));
            if (revision != null && !revision.isBlank()) ids.add(new Alias(run, "revision", revision));
            if (ids.isEmpty()) ids.add(new Alias(run, "payload", fallback));
            var slots = new TreeSet<Long>();
            ids.forEach(id -> { if (aliases.containsKey(id)) slots.add(aliases.get(id)); });
            long slot = slots.isEmpty() ? sequence++ : slots.first();
            T best = null;
            for (long old : slots) {
                T candidate = rows.remove(old);
                if (best == null || preference.compare(candidate, best) > 0) best = candidate;
                ids.addAll(groups.remove(old));
            }
            if (best == null || preference.compare(row, best) > 0) best = row;
            rows.put(slot, best);
            groups.put(slot, ids);
            ids.forEach(id -> aliases.put(id, slot));
        }

        List<T> values() { return List.copyOf(rows.values()); }
    }
    static KafkaProducer<String, String> producer(String bootstrap) {
        return producer(bootstrap, "lz4");
    }

    static KafkaProducer<String, String> producer(String bootstrap, String compression) {
        return new KafkaProducer<>(Map.of("bootstrap.servers", bootstrap, "acks", "all",
                "enable.idempotence", true, "max.block.ms", 5000, "delivery.timeout.ms", 30000,
                "compression.type", compression),
                new StringSerializer(), new StringSerializer());
    }

    static KafkaConsumer<String, String> consumer(String bootstrap) {
        return new KafkaConsumer<>(Map.of("bootstrap.servers", bootstrap, "enable.auto.commit", false,
                "auto.offset.reset", "earliest", "allow.auto.create.topics", false, "max.poll.records", 256,
                "isolation.level", "read_committed"),
                new StringDeserializer(), new StringDeserializer());
    }

    static Map<String, String> options(String[] args, String... allowed) {
        var keys = Set.of(allowed);
        var options = new HashMap<String, String>();
        for (int i = 0; i < args.length; i++) {
            String option = args[i];
            if (!option.startsWith("--") || !keys.contains(option.substring(2)))
                throw new IllegalArgumentException("Unknown argument " + option);
            if (i + 1 == args.length || args[i + 1].startsWith("--"))
                throw new IllegalArgumentException("Missing value for " + option);
            if (options.putIfAbsent(option.substring(2), args[++i]) != null)
                throw new IllegalArgumentException("Duplicate argument " + option);
        }
        return options;
    }

    static String required(Map<String, String> options, String name) {
        String value = options.get(name);
        if (value == null || value.isBlank()) throw new IllegalArgumentException("Required --" + name);
        return value;
    }

    static boolean flag(Map<String, String> options, String name, boolean fallback) {
        return switch (options.getOrDefault(name, Boolean.toString(fallback))) {
            case "true" -> true;
            case "false" -> false;
            default -> throw new IllegalArgumentException("Expected true/false for --" + name);
        };
    }

    static JsonNode microsecondFields(JsonNode node) {
        return cn.ship716.nav.contract.WireTimingFields.microsecondFields(node);
    }
}
