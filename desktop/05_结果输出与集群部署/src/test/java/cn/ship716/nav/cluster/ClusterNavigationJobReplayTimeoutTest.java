package cn.ship716.nav.cluster;



import org.junit.Test;



import cn.ship716.nav.contract.ImageFrameEvent;

import cn.ship716.nav.fusion.FastLaneEnvelope;

import cn.ship716.nav.replay.NavInputEvent;

import com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.flink.api.connector.source.ReaderOutput;

import org.apache.flink.api.connector.source.Source;

import org.apache.flink.api.java.tuple.Tuple3;



import java.lang.reflect.Proxy;

import java.util.ArrayList;

import java.util.List;

import java.util.Map;

import java.util.Set;

import java.util.concurrent.CompletableFuture;



import static java.util.concurrent.TimeUnit.MILLISECONDS;

import static org.junit.Assert.*;



public class ClusterNavigationJobReplayTimeoutTest {

    @Test public void defaultsKeepExistingIdleTimeoutAndGiveFinishAckFiveMinutes() {

        var timeouts = ClusterNavigationJob.ReplayTimeouts.from(Map.of());

        assertEquals(60_000L, timeouts.idleMs());

        assertEquals(300_000L, timeouts.clipFinishMs());

        assertEquals(420_000L, ClusterNavigationJob.ReplayTimeouts.from(Map.of("idle-timeout-ms", "420000")).clipFinishMs());

    }



    @Test public void cliOverrideChangesOnlyFinishAckTimeout() {

        var options = KafkaSupport.options(new String[]{"--idle-timeout-ms", "60000", "--clip-finish-timeout-ms", "2000"},

                "idle-timeout-ms", "clip-finish-timeout-ms");

        var timeouts = ClusterNavigationJob.ReplayTimeouts.from(options);

        assertFalse(timeouts.clipFinishExpired(MILLISECONDS.toNanos(2_000) - 1));

        assertTrue(timeouts.clipFinishExpired(MILLISECONDS.toNanos(2_000)));

        assertFalse(timeouts.idleExpired(MILLISECONDS.toNanos(2_000), false));

        assertTrue(timeouts.idleExpired(MILLISECONDS.toNanos(60_000), false));

        assertFalse(timeouts.idleExpired(MILLISECONDS.toNanos(60_000), true));

        assertTrue(timeouts.idleExpired(MILLISECONDS.toNanos(90_000), true));

        assertEquals(1L, ClusterNavigationJob.ReplayTimeouts.from(Map.of("clip-finish-timeout-ms", "1")).clipFinishMs());

        assertThrows(IllegalArgumentException.class, () -> ClusterNavigationJob.ReplayTimeouts.from(Map.of("clip-finish-timeout-ms", "0")));

        assertThrows(IllegalArgumentException.class, () -> ClusterNavigationJob.ReplayTimeouts.from(Map.of("clip-finish-timeout-ms", "-1")));

    }

    @Test public void mainOptionsWhitelistAcceptsActualArgumentsAndRejectsDuplicates() {

        var parsed = ClusterNavigationJob.parseOptions(new String[]{"--scenario-id", "s", "--run-id", "r", "--raw-jpeg", "true",

                "--clip-slices", "4", "--checkpoint-dir", "file:///tmp/checkpoints"});

        assertEquals("true", parsed.get("raw-jpeg"));

        assertEquals("4", parsed.get("clip-slices"));

        assertEquals("file:///tmp/checkpoints", parsed.get("checkpoint-dir"));

        assertThrows(IllegalArgumentException.class, () -> ClusterNavigationJob.parseOptions(new String[]{"--raw-jpeg", "true", "--raw-jpeg", "false"}));

        assertThrows(IllegalArgumentException.class, () -> ClusterNavigationJob.parseOptions(new String[]{"--not-allowed", "x"}));

    }



    @Test public void replaySplitSerializerPreservesNextSequenceAndReadsLegacyV2Json() throws Exception {

        var serializer = new ClusterNavigationJob.ReplaySplitSerializer();

        var split = new ClusterNavigationJob.ReplaySplit(7L, 2, java.util.Set.of("ack"), "clip", true, null, 42L);

        var restored = serializer.deserialize(2, serializer.serialize(split));

        assertEquals(42L, restored.nextSeq());

        String oldV2 = "{\"next\":7,\"completed\":2,\"acknowledged\":[\"ack\"],\"waiting\":null,\"terminal\":false,\"last\":null}";

        assertEquals(0L, serializer.deserialize(2, oldV2.getBytes(java.nio.charset.StandardCharsets.UTF_8)).nextSeq());

    }



    @Test public void replayReaderRestoresNextSeqFromCheckpointSplit() throws Exception {

        var sourceType = Class.forName(ClusterNavigationJob.class.getName() + "$ReplaySource");

        var constructor = sourceType.getDeclaredConstructor(String.class, String.class, String.class,

                String.class, boolean.class, int.class, ClusterNavigationJob.ReplayTimeouts.class, Map.class);

        constructor.setAccessible(true);

        @SuppressWarnings("unchecked")

        var source = (Source<Tuple3<String, String, String>, ClusterNavigationJob.ReplaySplit, Boolean>)

                constructor.newInstance("127.0.0.1:1", "s", "r", "token", true, 1,

                        ClusterNavigationJob.ReplayTimeouts.from(Map.of()), Map.of());

        var json = new ObjectMapper();

        var sequences = new ArrayList<Long>();

        var output = (ReaderOutput<?>) Proxy.newProxyInstance(ReaderOutput.class.getClassLoader(),

                new Class<?>[]{ReaderOutput.class}, (proxy, method, args) -> {

                    if (!method.getName().equals("collect")) throw new UnsupportedOperationException(method.getName());

                    sequences.add(FastLaneEnvelope.decode(json, (String) ((Tuple3<?, ?, ?>) args[0]).f2).seq());

                    return null;

                });

        try (var reader = source.createReader(null)) {

            var restoredSplit = new ClusterNavigationJob.ReplaySplit(7L, 0, Set.of(), null, false, null, 42L);

            reader.addSplits(List.of(restoredSplit));

            var discovery = reader.getClass().getDeclaredField("discovery");

            discovery.setAccessible(true);

            ((CompletableFuture<?>) discovery.get(reader)).cancel(true);



            var emit = reader.getClass().getDeclaredMethod("emit", ReaderOutput.class, NavInputEvent.class,

                    boolean.class, long.class);

            emit.setAccessible(true);

            for (int i = 1; i <= 2; i++) {

                var event = NavInputEvent.image(new ImageFrameEvent("s", "r", "clip", i, i, "frame.jpg", i), false);

                emit.invoke(reader, output, event, false, System.nanoTime());

            }

            assertEquals(List.of(42L, 43L), sequences);

            var checkpoint = reader.snapshotState(1L);

            assertEquals(1, checkpoint.size());

            assertEquals(44L, checkpoint.get(0).nextSeq());

        }

    }


    @Test public void independentReplayLanesPreserveContiguousImageOrderAndBypassGlobalRadarGaps() throws Exception {
        assertEquals(List.of(KafkaSupport.IMAGE, KafkaSupport.REVISION), ClusterNavigationJob.ReplayLane.IMAGE.topics());
        assertEquals(List.of(KafkaSupport.RADAR), ClusterNavigationJob.ReplayLane.RADAR.topics());
        var sourceType = Class.forName(ClusterNavigationJob.class.getName() + "$ReplaySource");
        var constructor = sourceType.getDeclaredConstructor(String.class, String.class, String.class, String.class,
                boolean.class, int.class, ClusterNavigationJob.ReplayTimeouts.class, Map.class,
                ClusterNavigationJob.ReplayLane.class);
        constructor.setAccessible(true);
        var source = (Source<Tuple3<String, String, String>, ClusterNavigationJob.ReplaySplit, Boolean>)
                constructor.newInstance("127.0.0.1:1", "s", "r", "token", true, 1,
                        ClusterNavigationJob.ReplayTimeouts.from(Map.of()), Map.of(), ClusterNavigationJob.ReplayLane.IMAGE);
        var mapper = new ObjectMapper();
        var emitted = new ArrayList<String>();
        var output = (ReaderOutput<?>) Proxy.newProxyInstance(ReaderOutput.class.getClassLoader(),
                new Class<?>[]{ReaderOutput.class}, (proxy, method, args) -> {
                    if (!method.getName().equals("collect")) throw new UnsupportedOperationException(method.getName());
                    emitted.add((String) ((Tuple3<?, ?, ?>) args[0]).f2);
                    return null;
                });
        try (var reader = source.createReader(null)) {
            reader.addSplits(List.of(new ClusterNavigationJob.ReplaySplit(0L, 0, Set.of(), null, false, null, 0L)));
            var discovery = reader.getClass().getDeclaredField("discovery"); discovery.setAccessible(true);
            ((CompletableFuture<?>) discovery.get(reader)).cancel(true);
            var emit = reader.getClass().getDeclaredMethod("emit", ReaderOutput.class, NavInputEvent.class,
                    boolean.class, long.class); emit.setAccessible(true);
            for (int i = 0; i < 2; i++) emit.invoke(reader, output,
                    NavInputEvent.image(new ImageFrameEvent("s", "r", "clip", i + 1, i + 1, "frame.jpg", i + 1), false),
                    false, System.nanoTime());
        }
        assertEquals(2, emitted.size());
        assertEquals(0L, FastLaneEnvelope.decode(mapper, emitted.get(0)).seq());
        assertEquals(1L, FastLaneEnvelope.decode(mapper, emitted.get(1)).seq());
    }

    @Test public void radarReplayLaneEmitsDirectArrivalWithoutImageSequenceEnvelope() throws Exception {
        var sourceType = Class.forName(ClusterNavigationJob.class.getName() + "$ReplaySource");
        var constructor = sourceType.getDeclaredConstructor(String.class, String.class, String.class, String.class,
                boolean.class, int.class, ClusterNavigationJob.ReplayTimeouts.class, Map.class,
                ClusterNavigationJob.ReplayLane.class);
        constructor.setAccessible(true);
        var source = (Source<Tuple3<String, String, String>, ClusterNavigationJob.ReplaySplit, Boolean>)
                constructor.newInstance("127.0.0.1:1", "s", "r", "token", true, 1,
                        ClusterNavigationJob.ReplayTimeouts.from(Map.of()), Map.of(), ClusterNavigationJob.ReplayLane.RADAR);
        var emitted = new ArrayList<String>();
        var output = (ReaderOutput<?>) Proxy.newProxyInstance(ReaderOutput.class.getClassLoader(),
                new Class<?>[]{ReaderOutput.class}, (proxy, method, args) -> {
                    if (!method.getName().equals("collect")) throw new UnsupportedOperationException(method.getName());
                    emitted.add((String) ((Tuple3<?, ?, ?>) args[0]).f2);
                    return null;
                });
        try (var reader = source.createReader(null)) {
            reader.addSplits(List.of(new ClusterNavigationJob.ReplaySplit(0L, 0, Set.of(), null, false, null, 0L)));
            var discovery = reader.getClass().getDeclaredField("discovery"); discovery.setAccessible(true);
            ((CompletableFuture<?>) discovery.get(reader)).cancel(true);
            var active = reader.getClass().getDeclaredField("activeAssigned"); active.setAccessible(true);
            active.setBoolean(reader, true);
            var pending = reader.getClass().getDeclaredField("pending"); pending.setAccessible(true);
            var queued = (Map<Long, com.fasterxml.jackson.databind.JsonNode>) pending.get(reader);
            var radar = NavInputEvent.radar(new cn.ship716.nav.contract.RadarSweepEvent(
                    "s", "r", "clip", 1, 1, List.of()));
            var envelope = KafkaSupport.JSON.createObjectNode().put("sequence", 1);
            envelope.set("event", KafkaSupport.JSON.valueToTree(radar));
            envelope.put("radar_end", false);
            var decode = reader.getClass().getDeclaredMethod("radarReplayEnvelope", String.class);
            decode.setAccessible(true);
            var fields = (com.fasterxml.jackson.databind.JsonNode) decode.invoke(reader, envelope.toPrettyString());
            assertEquals(1L, fields.path("sequence").asLong());
            assertEquals(radar, KafkaSupport.JSON.readValue(fields.path("radarPayload").asText(), NavInputEvent.class));
            queued.put(1L, fields);
            assertEquals(org.apache.flink.core.io.InputStatus.MORE_AVAILABLE,
                    reader.pollNext((ReaderOutput<Tuple3<String, String, String>>) output));
        }
        assertEquals(1, emitted.size());
        assertTrue(emitted.get(0).startsWith(cn.ship716.nav.fusion.FastLaneFusionFunction.RADAR_ARRIVAL_PREFIX));
        assertFalse(FastLaneEnvelope.isEnvelope(emitted.get(0)));
        String emittedRadar = emitted.get(0).substring(cn.ship716.nav.fusion.FastLaneFusionFunction.RADAR_ARRIVAL_PREFIX.length());
        assertEquals("clip", KafkaSupport.JSON.readValue(emittedRadar, NavInputEvent.class).clipId());
    }

    @Test public void frameJournalPreservesWireTimingProjectionAndSweepDiagnostics() throws Exception {
        var mapper = KafkaSupport.JSON;
        var codec = new cn.ship716.nav.fusion.FrameJournalCodec(mapper);
        var cluster = new cn.ship716.nav.fusion.RadarBoxClusterer.Cluster(101L, 24.0, 3, .8, 0.0, 0.0, 123.0, 345.0);
        var assess = new cn.ship716.nav.fusion.RadarBackgroundModel.Assessment(1, .75, "PERSISTENT_BACKGROUND_CANDIDATE");
        var custom = new cn.ship716.nav.fusion.FrameTracks("s", "r", "c", 100, 120, 1, "frame.jpg", 101L,
                "ok", List.of(), .75, "d", 1.25, 100L, 101L,
                cn.ship716.nav.fusion.FrameTracks.SensorStatus.AVAILABLE,
                cn.ship716.nav.fusion.FrameTracks.SensorStatus.AVAILABLE, List.of(cluster), List.of(assess), List.of(cluster));
        var plain = KafkaSupport.microsecondFields(mapper.valueToTree(custom));
        var decoder = new cn.ship716.nav.fusion.FrameJournalCodec.Decoder(mapper);
        var unpacked = decoder.unpack(codec.encode(custom));
        // A tree read normalizes integral node types and ignores property order.
        assertEquals(mapper.readTree(plain.toString()), mapper.readTree(unpacked.journal()));
        assertEquals(750, mapper.readTree(unpacked.journal()).path("inference_us").asInt());
        assertEquals(1250, mapper.readTree(unpacked.journal()).path("detection_http_latency_us").asInt());
        assertFalse(unpacked.metadata().has("radarPointAssessments"));
        assertEquals(unpacked.journal(), decoder.unpack(codec.encode(custom)).journal());
        String legacyFrame = "{\"frameIndex\":1}\n\"radarClusters\":[],\"shadowRadarClusters\":[],\"radarPointAssessments\":[]";
        var legacy = mapper.readTree(decoder.unpack(legacyFrame).journal());
        assertTrue(legacy.path("radarClusters").isArray());
        assertTrue(legacy.path("shadowRadarClusters").isArray());
        assertTrue(legacy.path("radarPointAssessments").isArray());
    }

    @Test public void entityStreamIsOptInAndEventsUseVersionedEntityKeys() throws Exception {
        var defaults = ClusterNavigationJob.parseOptions(new String[]{"--scenario-id", "scenario", "--run-id", "run"});
        assertFalse(KafkaSupport.flag(defaults, "enable-entity-stream", false));
        var enabled = ClusterNavigationJob.parseOptions(new String[]{"--scenario-id", "scenario", "--run-id", "run", "--enable-entity-stream", "true", "--entity-topic", "custom.entity.v2"});
        assertTrue(KafkaSupport.flag(enabled, "enable-entity-stream", false));
        assertEquals("scenario|run", KafkaSupport.key("scenario", "run"));
        assertEquals("scenario|run|entity-a", KafkaSupport.entityPartitionKey("scenario", "run", "entity-a"));
        var payload = KafkaSupport.JSON.readTree("{\"scenarioId\":\"scenario\",\"runId\":\"run\",\"eventTimeUs\":9,\"tracks\":[{\"track\":{\"targetId\":\"track-a\",\"canonicalEntityId\":\"entity-a\",\"entityVersion\":3,\"trackPhase\":\"CONFIRMED\"}}]}");
        var events = ClusterNavigationJob.entityEvents("tracks", payload, null);
        assertEquals(2, events.size());
        assertEquals(2, events.get(0).path("schemaVersion").asInt());
        assertTrue(events.get(0).path("eventId").isTextual());
        assertEquals("entity-a", events.get(0).path("canonicalEntityId").asText());
        assertEquals(3L, events.get(0).path("entityVersion").asLong());
        assertEquals("entity_frame", events.get(1).path("type").asText());
        assertEquals("track-a", events.get(1).path("trackletIds").get(0).asText());
    }}

