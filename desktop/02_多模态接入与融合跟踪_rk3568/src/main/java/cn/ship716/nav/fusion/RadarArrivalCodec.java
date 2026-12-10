package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.FusionConfig;
import cn.ship716.nav.contract.RadarPoint;
import cn.ship716.nav.contract.RadarSweepEvent;
import cn.ship716.nav.replay.NavInputEvent;
import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.core.StreamWriteFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;

/** Internal radar-source transport. The external Kafka schema remains JSON. */
public final class RadarArrivalCodec {
    public static final String PREFIX = "__PREPARED_RADAR_ARRIVAL__:";
    public static final String LOCAL_PREFIX = "__LOCAL_PREPARED_RADAR_ARRIVAL__:";
    private static final int MAX_LOCAL_ARRIVALS = 96;
    private static final java.util.LinkedHashMap<String, LocalArrival> LOCAL = new java.util.LinkedHashMap<>();
    private static final int MAX_GRAPH_BYTES = 512 * 1024;
    private static final int POINT_BYTES = Long.BYTES + 11 * Double.BYTES + 1;
    private static final ObjectMapper JSON = new ObjectMapper(JsonFactory.builder()
            .enable(StreamReadFeature.USE_FAST_DOUBLE_PARSER)
            .enable(StreamWriteFeature.USE_FAST_DOUBLE_WRITER).build());
    private static final com.fasterxml.jackson.databind.ObjectReader EVENT = JSON.readerFor(NavInputEvent.class)
            .with(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private static final com.fasterxml.jackson.databind.ObjectReader SHADOW = JSON.readerForListOf(RadarBoxClusterer.Cluster.class);

    record Arrival(RadarSweepEvent sweep, boolean ordered, RadarBoxClusterer.PreparedRadar prepared) {}
    private record LocalArrival(String raw, Arrival arrival) {}

    private RadarArrivalCodec() {}

    // A worker-local cache hands immutable objects between colocated operators.
    // The raw sweep remains on the edge for recovery and remote placement.
    public static String prepareLocal(String payload, boolean ordered, FusionConfig config) throws IOException {
        long received = PipelineTiming.wallTimeUs();
        var sweep = sweep(payload);
        PipelineTiming.radar("radar_preparation_start", sweep, received);
        var prepared = new RadarBoxClusterer(config).prepareRadar(sweep);
        PipelineTiming.radar("radar_preparation_result", sweep, PipelineTiming.wallTimeUs());
        var arrival = new Arrival(sweep, ordered, prepared);
        String token = java.util.UUID.randomUUID().toString();
        synchronized (LOCAL) {
            if (LOCAL.size() >= MAX_LOCAL_ARRIVALS) LOCAL.remove(LOCAL.keySet().iterator().next());
            LOCAL.put(token, new LocalArrival(payload, arrival));
        }
        return LOCAL_PREFIX + (ordered ? "1" : "0") + token + "\n" + payload;
    }

    static Arrival decodeLocal(String value) throws IOException {
        int offset = LOCAL_PREFIX.length();
        int separator = value.indexOf('\n', offset);
        if (separator != offset + 37) throw new IOException("Invalid local radar arrival envelope");
        boolean ordered = value.charAt(offset) == '1';
        String token = value.substring(offset + 1, separator);
        String payload = value.substring(separator + 1);
        LocalArrival cached;
        synchronized (LOCAL) {
            cached = LOCAL.remove(token);
        }
        if (cached != null && cached.arrival().ordered() == ordered && cached.raw().equals(payload)) return cached.arrival();
        return new Arrival(sweep(payload), ordered, null);
    }

    private static RadarSweepEvent sweep(String payload) throws IOException {
        NavInputEvent event = EVENT.readValue(payload);
        if (event.sweep() == null) throw new IOException("Radar arrival carried no sweep");
        return event.sweep();
    }

    public static String encode(String payload, boolean ordered, FusionConfig config) throws IOException {
        long received = PipelineTiming.wallTimeUs();
        var sweep = sweep(payload);
        PipelineTiming.radar("radar_preparation_start", sweep, received);
        String encoded = encode(sweep, ordered, config);
        PipelineTiming.radar("radar_preparation_result", sweep, PipelineTiming.wallTimeUs());
        return encoded;
    }

    static String encode(RadarSweepEvent sweep, boolean ordered, FusionConfig config) throws IOException {
        var prepared = new RadarBoxClusterer(config).prepareRadar(sweep);
        var bytes = new ByteArrayOutputStream();
        try (var output = new DataOutputStream(bytes)) {
            output.writeUTF(sweep.scenarioId());
            output.writeUTF(sweep.runId());
            output.writeUTF(sweep.clipId());
            output.writeLong(sweep.eventTimeUs());
            output.writeLong(sweep.emittedAtUs());
            output.writeBoolean(ordered);
            output.writeInt(sweep.points().size());
            for (var point : sweep.points()) writePoint(output, point);
            writeGeometry(output, prepared);
        }
        return PREFIX + Base64.getEncoder().encodeToString(bytes.toByteArray());
    }

    static Arrival decode(String value) throws IOException {
        byte[] bytes;
        try {
            bytes = Base64.getDecoder().decode(value.substring(PREFIX.length()));
        } catch (IllegalArgumentException invalid) {
            throw new IOException("Invalid radar arrival packet", invalid);
        }
        try (var input = new DataInputStream(new ByteArrayInputStream(bytes))) {
            String scenario = input.readUTF();
            String run = input.readUTF();
            String clip = input.readUTF();
            long time = input.readLong();
            long emitted = input.readLong();
            boolean ordered = input.readBoolean();
            int count = count(input, POINT_BYTES);
            var points = new ArrayList<RadarPoint>(count);
            for (int i = 0; i < count; i++) points.add(readPoint(input));
            var sweep = new RadarSweepEvent(scenario, run, clip, time, emitted, points);
            var prepared = readGeometry(input, sweep);
            if (input.available() != 0) throw new IOException("Trailing radar arrival packet bytes");
            return new Arrival(sweep, ordered, prepared);
        }
    }

    private static void writePoint(DataOutputStream output, RadarPoint p) throws IOException {
        output.writeLong(p.eventTimeUs());
        output.writeDouble(p.rangeM());
        output.writeDouble(p.dopplerMps());
        output.writeDouble(p.compVelocityMps());
        output.writeDouble(p.azimuthDeg());
        output.writeDouble(p.elevationDeg());
        output.writeDouble(p.powerDb());
        output.writeDouble(p.x());
        output.writeDouble(p.y());
        output.writeDouble(p.z());
        output.writeDouble(p.u());
        output.writeDouble(p.v());
        output.writeBoolean(p.inImageFov());
    }

    private static RadarPoint readPoint(DataInputStream input) throws IOException {
        return new RadarPoint(input.readLong(), input.readDouble(), input.readDouble(), input.readDouble(),
                input.readDouble(), input.readDouble(), input.readDouble(), input.readDouble(), input.readDouble(),
                input.readDouble(), input.readDouble(), input.readDouble(), input.readBoolean());
    }

    private static void writeGeometry(DataOutputStream output, RadarBoxClusterer.PreparedRadar prepared) throws IOException {
        var points = prepared.sweep().points();
        var neighbors = prepared.sweep().neighbors();
        long graphBytes = points.size() * (24L + Integer.BYTES)
                + neighbors.stream().mapToLong(list -> (long)list.size() * Integer.BYTES).sum();
        if (graphBytes > MAX_GRAPH_BYTES) {
            // The authoritative stage can recompute large graphs from the exact raw sweep.
            output.writeBoolean(false);
            return;
        }
        output.writeBoolean(true);
        output.writeInt(points.size());
        for (int i = 0; i < points.size(); i++) {
            var point = points.get(i);
            output.writeInt(point.indexed().index());
            output.writeDouble(point.x());
            output.writeDouble(point.z());
            List<Integer> adjacent = neighbors.get(i);
            output.writeInt(adjacent.size());
            for (int index : adjacent) output.writeInt(index);
        }
        byte[] shadow = JSON.writeValueAsBytes(prepared.shadow());
        output.writeInt(shadow.length);
        output.write(shadow);
    }

    private static RadarBoxClusterer.PreparedRadar readGeometry(DataInputStream input,
                                                               RadarSweepEvent sweep) throws IOException {
        if (!input.readBoolean()) return null;
        int count = count(input, 24);
        if (count > sweep.points().size()) throw new IOException("Too many prepared radar points");
        var points = new ArrayList<RadarBoxClusterer.PolarPoint>(count);
        var neighbors = new ArrayList<List<Integer>>(count);
        for (int i = 0; i < count; i++) {
            int index = index(input, sweep.points().size());
            points.add(new RadarBoxClusterer.PolarPoint(new RadarBoxClusterer.IndexedPoint(index, sweep.points().get(index)),
                    input.readDouble(), input.readDouble()));
            int size = count(input, Integer.BYTES);
            if (size > count) throw new IOException("Too many prepared neighbors");
            var adjacent = new ArrayList<Integer>(size);
            for (int j = 0; j < size; j++) adjacent.add(index(input, count));
            neighbors.add(adjacent);
        }
        List<RadarBoxClusterer.Cluster> shadow = SHADOW.readValue(input.readNBytes(count(input, 1)));
        return new RadarBoxClusterer.PreparedRadar(sweep.eventTimeUs(),
                new RadarBoxClusterer.PreparedSweep(points, neighbors), shadow);
    }

    private static int count(DataInputStream input, int minimumBytes) throws IOException {
        int value = input.readInt();
        if (value < 0 || value > input.available() / minimumBytes) throw new IOException("Invalid radar packet length");
        return value;
    }

    private static int index(DataInputStream input, int limit) throws IOException {
        int value = input.readInt();
        if (value < 0 || value >= limit) throw new IOException("Invalid radar point index");
        return value;
    }
}
