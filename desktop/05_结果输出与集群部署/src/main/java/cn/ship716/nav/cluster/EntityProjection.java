package cn.ship716.nav.cluster;

import cn.ship716.nav.contract.EntityIdentity.TrackPhase;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.*;

import static cn.ship716.nav.cluster.KafkaSupport.*;

/** Replayable, run-scoped projection. Kafka offsets and partition scan order are not business clocks. */
public final class EntityProjection {
    public record Entity(String canonicalEntityId, long entityVersion, TrackPhase phase,
                         Map<String, JsonNode> tracks, Map<String, JsonNode> alerts,
                         Map<String, List<JsonNode>> history) {}
    public record View(Map<String, Entity> entities, Map<String, String> aliases, Map<String, JsonNode> legacyTracks) {
        public long confirmedCount() {
            return entities.values().stream().filter(e -> e.phase() == TrackPhase.CONFIRMED).count();
        }
    }
    public record Statistics(long confirmed, long tentative, long legacy, long aliases) {}

    private record Event(String id, String root, long version, long time, JsonNode body) {}
    private record Position(String clip, long time, String id) implements Comparable<Position> {
        @Override public int compareTo(Position other) {
            int result = Long.compare(time, other.time);
            if (result == 0) result = clip.compareTo(other.clip);
            return result == 0 ? id.compareTo(other.id) : result;
        }
    }
    private record TrackKey(String root, String tracklet) {}
    private record Change(Event event, String id, String rollbackOf, String operation, String survivor,
                          String other, Set<String> members, Map<String, Long> before, Map<String, Long> after) {}
    private static final Comparator<Event> EVENT_TIME = Comparator.comparingLong(Event::time).thenComparing(Event::id);
    private static final Comparator<Event> TRACK_VERSION = Comparator.comparingLong(Event::version).thenComparing(EVENT_TIME);
    private static final class Run {
        final Map<String, Event> events = new LinkedHashMap<>();
        final List<Event> legacy = new ArrayList<>();
    }
    private final Map<String, Run> runs = new HashMap<>();

    public boolean accept(String recordKey, JsonNode input) {
        String domain = runKey(recordKey);
        if (domain == null || input == null || !input.isObject()) return false;
        var node = normalized(input);
        String scenario = text(node, "scenarioId"), run = text(node, "runId");
        if (scenario == null || run == null || !matchesRunKey(recordKey, run, scenario) || !belongs(node, scenario, run))
            return false;
        String root = firstText(text(node, "canonicalEntityId"), text(node.path("track"), "canonicalEntityId"),
                text(node.path("alert"), "canonicalEntityId"), text(node.path("identityChange"), "survivorEntityId"));
        if (!domain.equals(recordKey) && (root == null || !recordKey.equals(domain + "|" + root))) return false;
        if (root != null && root.contains("|")) return false;
        if (schemaVersion(node) < 2 && text(node, "eventId") == null) {
            if (node.path("tracks").isArray()) acceptLegacyFrame(domain, node);
            else acceptLegacyTrack(domain, node);
            return true;
        }
        String id = text(node, "eventId");
        long version = node.has("entityVersion") ? entityVersion(node) : entityVersion(node.path("track"));
        if (id == null || version < 0) return false;
        return runs.computeIfAbsent(domain, ignored -> new Run()).events.putIfAbsent(id,
                new Event(id, root, version,
                        node.path("eventTimeUs").asLong(node.path("track").path("eventTimeUs").asLong()), node)) == null;
    }

    private static boolean belongs(JsonNode node, String scenario, String run) {
        for (String child : List.of("track", "alert", "identityChange", "revisionReceipt")) {
            var part = node.path(child);
            if (!sameDomain(part, scenario, run)) return false;
        }
        for (var alias : node.path("commit").path("riskAliases"))
            if (!sameDomain(alias, scenario, run)) return false;
        return true;
    }

    private static boolean sameDomain(JsonNode node, String scenario, String run) {
        return (!node.hasNonNull("scenarioId") || scenario.equals(text(node, "scenarioId")))
                && (!node.hasNonNull("runId") || run.equals(text(node, "runId")));
    }

    void acceptLegacyFrame(String domain, JsonNode input) {
        var frame = normalized(input);
        for (var observation : frame.path("tracks")) {
            var row = JSON.createObjectNode();
            row.set("track", observation.path("track"));
            row.set("eventTimeUs", frame.path("eventTimeUs"));
            for (var key : List.of("scenarioId", "runId", "clipId")) {
                if (frame.hasNonNull(key)) row.set(key, frame.get(key));
            }
            copyObservationFields(observation, row);
            acceptLegacyTrack(domain, row);
        }
    }

    void acceptLegacyTrack(String domain, JsonNode input) {
        var row = normalized(input);
        var track = row.path("track");
        if (!track.isObject() && text(row, "targetId") != null) track = row;
        if (!track.isObject() || text(track, "targetId") == null || schemaVersion(row) >= 2) return;
        int separator = domain.indexOf('|');
        String scenario = domain.substring(0, separator), run = domain.substring(separator + 1);
        if (!sameDomain(row, scenario, run) || !sameDomain(track, scenario, run)) return;
        var body = JSON.createObjectNode();
        body.set("track", track);
        copyObservationFields(row, body);
        runs.computeIfAbsent(domain, ignored -> new Run()).legacy.add(new Event(track.toString(),
                text(track, "canonicalEntityId"), entityVersion(track),
                track.path("eventTimeUs").asLong(row.path("eventTimeUs").asLong()), body));
    }

    private static void copyObservationFields(JsonNode source, ObjectNode destination) {
        for (var key : List.of("snapshot", "associationExplanation", "radarPrediction", "cluster", "radarStatus")) {
            if (source.has(key)) destination.set(key, source.get(key).deepCopy());
        }
    }

    /** Independent view for readers of the original tracklet journal. */
    public Map<String, JsonNode> legacyView(String scenario, String run, long eventTimeUs) {
        return legacyAt(runs.get(key(scenario, run)), eventTimeUs, false);
    }

    private static Map<String, JsonNode> legacyAt(Run run, long through, boolean unresolvedOnly) {
        if (run == null) return Map.of();
        var rows = new TreeMap<String, Event>();
        for (var event : run.legacy) {
            if (event.time() > through) continue;
            rows.merge(text(event.body().path("track"), "targetId"), event, (a, b) -> EVENT_TIME.compare(a, b) >= 0 ? a : b);
        }
        var result = new TreeMap<String, JsonNode>();
        rows.forEach((id, event) -> {
            var track = (ObjectNode) event.body().path("track").deepCopy();
            if (unresolvedOnly) {
                if (event.root() != null) return;
                track.put("trackPhase", TrackPhase.LEGACY.name());
            }
            copyObservationFields(event.body(), track);
            result.put(id, track);
        });
        return Collections.unmodifiableMap(result);
    }

    public View view(String scenario, String run) { return viewAt(scenario, run, Long.MAX_VALUE); }

    /** State at a replay position, rebuilt from the same immutable events as the latest view. */
    public View viewAt(String scenario, String run, long eventTimeUs) {
        return project(runs.get(key(scenario, run)), eventTimeUs, Long.MAX_VALUE, false);
    }

    public View viewAsOf(String scenario, String run, long eventTimeUs, long visibleAtUs) {
        return project(runs.get(key(scenario, run)), eventTimeUs, visibleAtUs, false);
    }

    public View viewPostCommit(String scenario, String run, long eventTimeUs) {
        return project(runs.get(key(scenario, run)), eventTimeUs, Long.MAX_VALUE, true);
    }

    public Statistics statistics() {
        long confirmed = 0, tentative = 0, legacy = 0, aliases = 0;
        for (var run : runs.values()) {
            var view = project(run, Long.MAX_VALUE, Long.MAX_VALUE, false);
            confirmed += view.confirmedCount();
            tentative += view.entities().values().stream().filter(e -> e.phase() == TrackPhase.TENTATIVE).count();
            legacy += view.legacyTracks().size();
            aliases += view.aliases().size();
        }
        return new Statistics(confirmed, tentative, legacy, aliases);
    }

    private static View project(Run run, long through, long visibleAt, boolean postCommit) {
        if (run == null) return new View(Map.of(), Map.of(), Map.of());
        var events = run.events.values().stream().filter(event -> event.time() <= through
                && event.body().path("emittedAtUs").asLong(event.time()) <= visibleAt).toList();
        Event frame = events.stream().filter(event -> "entity_frame".equals(text(event.body(), "type")))
                .max(Comparator.comparing(event -> new Position(textOrEmpty(event.body(), "clipId"), event.time(), event.id())))
                .orElse(null);
        Set<String> active = frame == null ? null : strings(frame.body().path("trackletIds"));
        var tracks = new HashMap<TrackKey, Event>();
        var numbers = new HashMap<String, Event>();
        var samples = new HashMap<String, List<Event>>();
        for (var event : events) {
            String tracklet = text(event.body().path("track"), "targetId");
            if (tracklet == null) continue;
            samples.computeIfAbsent(tracklet, ignored -> new ArrayList<>()).add(event);
            var trackKey = new TrackKey(event.root(), tracklet);
            tracks.merge(trackKey, event, (a, b) -> TRACK_VERSION.compare(a, b) >= 0 ? a : b);
            String numberedRoot = firstText(text(event.body().path("track"), "canonicalEntityId"), event.root());
            if (numberedRoot != null && event.body().path("track").path("operatorNumber").isIntegralNumber())
                numbers.merge(numberedRoot, event, (a, b) -> EVENT_TIME.compare(a, b) >= 0 ? a : b);
        }
        var topology = new Topology(samples);
        orderedChanges(postCommit ? new ArrayList<>(run.events.values()) : events).forEach(topology::apply);
        var latest = new TreeMap<String, Event>();
        tracks.forEach((id, event) -> latest.merge(id.tracklet(), event, (a, b) -> EVENT_TIME.compare(a, b) >= 0 ? a : b));
        var builders = new TreeMap<String, EntityBuilder>();
        latest.forEach((tracklet, event) -> {
            if (active != null && event.time() <= frame.time() && !active.contains(tracklet)) return;
            String root = topology.owner(tracklet, event.root());
            if (root == null || topology.removed.contains(root) || topology.suppressed.contains(tracklet)) return;
            var track = event.body().path("track");
            TrackPhase phase = TrackPhase.fromJson(text(track, "trackPhase"));
            if (phase != TrackPhase.CONFIRMED && phase != TrackPhase.TENTATIVE) return;
            var builder = builders.computeIfAbsent(root, ignored -> new EntityBuilder());
            long version = Math.max(topology.versions.getOrDefault(root, 0L), root.equals(event.root()) ? event.version() : 0L);
            builder.version = Math.max(builder.version, version);
            var numbered = numbers.get(root);
            Long number = numbered == null ? null : numbered.body().path("track").path("operatorNumber").asLong();
            if (phase == TrackPhase.CONFIRMED && (number == null || number > 0)) builder.phase = phase;
            builder.tracks.put(tracklet, projectedTrack(track, event.body(), root, version, number));
            builder.history.put(tracklet, samples.get(tracklet).stream().sorted(EVENT_TIME)
                    .<JsonNode>map(sample -> sample.body().path("track").deepCopy()).distinct().toList());
        });
        record RiskSample(Event event, JsonNode alert) {}
        var latestAlerts = new HashMap<String, RiskSample>();
        var order = Comparator.<RiskSample>comparingLong(sample -> sample.alert().path("version").asLong())
                .thenComparing(RiskSample::event, EVENT_TIME);
        for (var event : events) {
            var candidates = new ArrayList<JsonNode>();
            candidates.add(event.body().path("alert"));
            event.body().path("commit").path("riskAliases").forEach(candidates::add);
            for (var alert : candidates) {
                String id = firstText(text(alert, "riskEpisodeId"), text(alert, "alertId"));
                if (id != null) latestAlerts.merge(id, new RiskSample(event, alert), (left, right) ->
                        order.compare(left, right) >= 0 ? left : right);
            }
        }
        latestAlerts.forEach((id, sample) -> {
            var alert = sample.alert();
            if (!alert.path("active").asBoolean()) return;
            String owner = text(alert, "targetId");
            if (owner != null && topology.suppressed.contains(owner)) return;
            String root = topology.owner(owner, sample.event().root());
            var builder = root == null ? null : builders.get(root);
            if (builder != null) builder.alerts.put(id, alert.deepCopy());
        });
        var entities = new TreeMap<String, Entity>();
        builders.forEach((id, builder) -> entities.put(id, builder.build(id)));
        var aliases = new TreeMap<String, String>();
        topology.parents.forEach((source, ignored) -> {
            String root = topology.resolve(source);
            if (root != null && !topology.removed.contains(root) && !source.equals(root)) aliases.put(source, root);
        });
        var legacy = new TreeMap<>(legacyAt(run, through, true));
        latest.forEach((tracklet, event) -> {
            if (topology.owner(tracklet, event.root()) != null || topology.suppressed.contains(tracklet)) legacy.remove(tracklet);
        });
        return new View(Collections.unmodifiableMap(entities), Collections.unmodifiableMap(aliases), Collections.unmodifiableMap(legacy));
    }

    private static JsonNode projectedTrack(JsonNode track, JsonNode observation, String root, long version, Long number) {
        var result = (ObjectNode) track.deepCopy();
        result.put("canonicalEntityId", root).put("entityVersion", version);
        copyObservationFields(observation, result);
        String label = number == null ? publicLabel(root) : number == 0 ? null : "船 #" + number;
        if (number != null) result.put("operatorNumber", number);
        if (number != null && number == 0) result.put("trackPhase", TrackPhase.TENTATIVE.name());
        var snapshot = result.path("snapshot");
        var identity = snapshot.path("identity");
        if (identity instanceof ObjectNode identityObject) {
            identityObject.put("canonicalEntityId", root).put("entityVersion", version).put("publicLabel", label);
        }
        result.put("publicLabel", label);
        if (!result.has("rangeUncertaintyM")) result.putNull("rangeUncertaintyM");
        return result;
    }

    private static String publicLabel(String root) {
        if (root == null) return null;
        int separator = root.lastIndexOf("/entity/");
        if (separator < 0) return root;
        String number = root.substring(separator + "/entity/".length());
        return number.matches("[1-9][0-9]*") ? "船 #" + number : root;
    }

    private static final class EntityBuilder {
        long version;
        TrackPhase phase = TrackPhase.TENTATIVE;
        final Map<String, JsonNode> tracks = new TreeMap<>(), alerts = new TreeMap<>();
        final Map<String, List<JsonNode>> history = new TreeMap<>();
        Entity build(String id) {
            return new Entity(id, version, phase, Map.copyOf(tracks), Map.copyOf(alerts), Map.copyOf(history));
        }
    }
    private static List<Change> orderedChanges(List<Event> events) {
        Comparator<Change> order = Comparator.<Change>comparingLong(c -> {
            var body = c.event().body();
            return body.path("revisionReceipt").path("emittedAtUs")
                    .asLong(body.path("emittedAtUs").asLong(c.event().time()));
        }).thenComparing(c -> c.event(), EVENT_TIME);
        var unique = new TreeMap<String, Change>();
        for (var event : events) {
            var body = event.body();
            var receipt = body.path("revisionReceipt");
            if (!receipt.isObject() && body.has("status")) receipt = body;
            var identity = body.path("identityChange");
            if (!identity.isObject()) identity = body;
            String operation = text(identity, "operation");
            if (operation == null && "TOMBSTONE".equalsIgnoreCase(text(body, "type"))) operation = "TOMBSTONE";
            if (operation == null && firstText(text(receipt, "rollbackOf"), text(body, "rollbackOf"), text(identity, "rollbackOf")) != null
                    && Set.of("applied", "rolled_back").contains(status(receipt))) operation = "ROLLBACK";
            if (operation == null || (receipt.hasNonNull("status")
                    && !Set.of("applied", "rolled_back").contains(status(receipt)))) continue;
            operation = operation.toUpperCase(Locale.ROOT);
            if (!Set.of("MERGE_ENTITY", "SPLIT_ENTITY", "TOMBSTONE", "REJECT_FALSE_TRACK", "ROLLBACK").contains(operation)) continue;
            String survivor = firstText(text(identity, "survivorEntityId"), event.root());
            String other = text(identity, "otherEntityId");
            var members = new TreeSet<>(strings(identity.path("memberTrackletIds")));
            if (members.isEmpty() && "REJECT_FALSE_TRACK".equals(operation)) {
                String target = firstText(text(receipt, "targetId"), text(body, "targetId"));
                if (target != null) members.add(target);
            }
            String id = firstText(text(receipt, "revisionId"), text(body, "revisionId"), text(identity, "revisionId"),
                    text(receipt, "commandId"), event.id());
            String rollback = firstText(text(receipt, "rollbackOf"), text(body, "rollbackOf"), text(identity, "rollbackOf"));
            var before = versions(receipt.path("beforeVersions"), body.path("beforeVersions"));
            var after = versions(receipt.path("afterVersions"), body.path("afterVersions"));
            if (after.isEmpty() && survivor != null && event.version() > 0) after.put(survivor, event.version());
            var change = new Change(event, id, rollback, operation, survivor, other, members, before, after);
            unique.merge(id, change, (a, b) -> order.compare(a, b) <= 0 ? a : b);
        }

        // Version transitions and rollback references impose causal order across partitions.
        var byRoot = new HashMap<String, List<Change>>();
        var incoming = new HashMap<String, Integer>();
        var outgoing = new HashMap<String, Set<String>>();
        for (var change : unique.values()) {
            change.after().keySet().forEach(root -> byRoot.computeIfAbsent(root, ignored -> new ArrayList<>()).add(change));
            if (unique.containsKey(change.rollbackOf() == null ? "" : change.rollbackOf()))
                link(change.rollbackOf(), change.id(), incoming, outgoing);
        }
        byRoot.forEach((root, changes) -> {
            changes.sort(Comparator.<Change>comparingLong(c -> c.after().get(root)).thenComparing(order));
            for (int i = 1; i < changes.size(); i++)
                link(changes.get(i - 1).id(), changes.get(i).id(), incoming, outgoing);
        });
        var ready = new PriorityQueue<>(order);
        unique.values().stream().filter(c -> !incoming.containsKey(c.id())).forEach(ready::add);
        var result = new ArrayList<Change>();
        while (!ready.isEmpty()) {
            var change = ready.remove();
            result.add(change);
            for (String dependent : outgoing.getOrDefault(change.id(), Set.of())) {
                if (incoming.merge(dependent, -1, Integer::sum) == 0) ready.add(unique.get(dependent));
            }
        }
        return result;
    }

    private static void link(String from, String to, Map<String, Integer> incoming, Map<String, Set<String>> outgoing) {
        if (!from.equals(to) && outgoing.computeIfAbsent(from, ignored -> new HashSet<>()).add(to))
            incoming.merge(to, 1, Integer::sum);
    }

    private static final class Topology {
        final Map<String, String> parents = new HashMap<>(), owners = new HashMap<>();
        final Map<String, Long> versions = new HashMap<>();
        final Set<String> removed = new HashSet<>(), suppressed = new HashSet<>();
        final Map<String, List<Runnable>> undo = new HashMap<>();
        final Map<String, List<Event>> samples;

        Topology(Map<String, List<Event>> samples) { this.samples = samples; }

        String resolve(String root) {
            var visited = new HashSet<String>();
            while (root != null && parents.containsKey(root)) {
                if (!visited.add(root)) return null;
                root = parents.get(root);
            }
            return root;
        }

        String owner(String tracklet, String fallback) {
            return resolve(tracklet == null ? fallback : owners.getOrDefault(tracklet, fallback));
        }

        void apply(Change change) {
            if (change.after().entrySet().stream().anyMatch(e -> versions.containsKey(e.getKey())
                    && versions.get(e.getKey()) >= e.getValue())
                    || change.before().entrySet().stream().anyMatch(e -> versions.getOrDefault(e.getKey(), 0L) > e.getValue())) return;
            if (change.rollbackOf() != null) {
                var actions = undo.remove(change.rollbackOf());
                if (actions == null) return;
                for (int i = actions.size() - 1; i >= 0; i--) actions.get(i).run();
            } else {
                var actions = new ArrayList<Runnable>();
                String survivor = resolve(change.survivor()), other = resolve(change.other());
                switch (change.operation()) {
                    case "MERGE_ENTITY" -> {
                        if (survivor == null || other == null || survivor.equals(other)) return;
                        for (String member : change.members()) {
                            String previous = owners.getOrDefault(member, priorRoot(member, change));
                            if (previous != null && !owners.containsKey(member)) {
                                // Preserve the pre-merge home even if later samples use the merged root.
                                owners.put(member, previous);
                            }
                        }
                        put(parents, other, survivor, actions);
                    }
                    case "SPLIT_ENTITY" -> {
                        if (survivor == null || other == null || survivor.equals(other) || change.members().isEmpty()) return;
                        for (String member : change.members()) {
                            String previous = owners.getOrDefault(member, priorRoot(member, change));
                            if (previous == null) previous = survivor;
                            owners.put(member, previous);
                            put(owners, member, other, actions);
                        }
                    }
                    case "REJECT_FALSE_TRACK" -> change.members().forEach(member -> add(suppressed, member, actions));
                    case "TOMBSTONE" -> {
                        if (survivor == null) return;
                        add(removed, change.survivor(), actions);
                    }
                    default -> { return; }
                }
                undo.put(change.id(), actions);
            }
            versions.putAll(change.after());
        }

        private String priorRoot(String member, Change change) {
            return samples.getOrDefault(member, List.of()).stream()
                    .filter(e -> e.root() != null && !e.id().equals(change.event().id()))
                    .filter(e -> change.before().containsKey(e.root())
                            ? e.version() <= change.before().get(e.root()) && e.time() <= change.event().time()
                            : e.time() < change.event().time())
                    .max(EVENT_TIME).map(Event::root).orElse(null);
        }

        private static void put(Map<String, String> map, String key, String value, List<Runnable> undo) {
            String previous = map.put(key, value);
            undo.add(() -> { if (previous == null) map.remove(key); else map.put(key, previous); });
        }

        private static void add(Set<String> set, String value, List<Runnable> undo) {
            if (set.add(value)) undo.add(() -> set.remove(value));
        }
    }

    private static Map<String, Long> versions(JsonNode preferred, JsonNode fallback) {
        var result = new TreeMap<String, Long>();
        (preferred.isObject() ? preferred : fallback).fields().forEachRemaining(entry -> {
            if (entry.getValue().isIntegralNumber()) result.put(entry.getKey(), entry.getValue().longValue());
        });
        return result;
    }

    private static Set<String> strings(JsonNode array) {
        var result = new TreeSet<String>();
        if (array.isArray()) array.forEach(value -> {
            if (value.isTextual() && !value.asText().isBlank()) result.add(value.asText());
        });
        return result;
    }

    static String text(JsonNode node, String field) {
        String value = node.path(field).asText(null);
        return value == null || value.isBlank() ? null : value;
    }

    private static String textOrEmpty(JsonNode node, String field) {
        return Objects.requireNonNullElse(text(node, field), "");
    }

    private static String firstText(String... values) {
        for (String value : values) if (value != null) return value;
        return null;
    }
}
