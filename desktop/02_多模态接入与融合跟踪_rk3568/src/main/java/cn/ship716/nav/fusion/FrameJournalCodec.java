package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.WireTimingFields;
import com.fasterxml.jackson.annotation.JsonFilter;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.core.StreamWriteFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectWriter;
import com.fasterxml.jackson.databind.ser.impl.SimpleBeanPropertyFilter;
import com.fasterxml.jackson.databind.ser.impl.SimpleFilterProvider;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;

/** Encodes frame metadata and immutable sweep diagnostics separately for the Kafka journal. */
public final class FrameJournalCodec {
    public static final String STREAM = "tracks_wire_v1";

    @JsonFilter("frameJournalMetadata")
    private abstract static class FrameMetadata {}

    private interface WireCluster {
        @JsonProperty("radar_sweep_time_us")
        long radarSweepTimeUs();
    }

    private static final String PACKED_RADAR = "@radar_arrays_v1\n";
    private record EncodedArray(List<RadarBoxClusterer.Cluster> rows, String binary) {}

    private final ObjectMapper metadata;
    private EncodedArray radar, shadow;
    private List<RadarBackgroundModel.Assessment> assessmentRows;
    private String assessmentBody;

    public FrameJournalCodec(ObjectMapper mapper) {
        metadata = mapper.copy().addMixIn(FrameTracks.class, FrameMetadata.class)
                .setFilterProvider(new SimpleFilterProvider().addFilter("frameJournalMetadata",
                        SimpleBeanPropertyFilter.serializeAllExcept("radarClusters",
                                "radarPointAssessments", "shadowRadarClusters")));
    }

    public String encode(FrameTracks frame) throws IOException {
        radar = array(frame.radarClusters(), radar);
        if (assessmentRows != frame.radarPointAssessments()) {
            assessmentBody = encodeAssessments(frame.radarPointAssessments());
            assessmentRows = frame.radarPointAssessments();
        }
        shadow = frame.shadowRadarClusters() == frame.radarClusters() ? radar : array(frame.shadowRadarClusters(), shadow);
        return metadata.writeValueAsString(frame) + "\n" + PACKED_RADAR + radar.binary()
                + "\n" + (shadow == radar ? "" : shadow.binary()) + "\n" + assessmentBody;
    }

    private EncodedArray array(List<RadarBoxClusterer.Cluster> rows, EncodedArray previous) throws IOException {
        if (previous != null && previous.rows() == rows) return previous;
        return new EncodedArray(rows, RadarClusterJournal.encode(rows));
    }

    // A standalone binary array keeps the full point diagnostics recoverable without
    // blocking the fusion mailbox on JSON encoding. The result writer emits the original schema.
    private static String encodeAssessments(List<RadarBackgroundModel.Assessment> rows) throws IOException {
        var bytes = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(bytes)) {
            out.writeInt(rows.size());
            for (var row : rows) {
                out.writeInt(row.pointIndex());
                out.writeDouble(row.backgroundProbability());
                out.writeUTF(row.label());
                out.writeDouble(row.staticClutterProbability());
                out.writeDouble(row.confirmedTargetOccupancy());
            }
        }
        return Base64.getEncoder().encodeToString(bytes.toByteArray());
    }

    private static List<RadarBackgroundModel.Assessment> decodeAssessments(String encoded) throws IOException {
        byte[] bytes;
        try {
            bytes = Base64.getDecoder().decode(encoded);
        } catch (IllegalArgumentException invalid) {
            throw new IOException("Invalid frame journal assessment array", invalid);
        }
        try (var input = new DataInputStream(new ByteArrayInputStream(bytes))) {
            int count = input.readInt();
            int minimumRowBytes = Integer.BYTES + 3 * Double.BYTES + Short.BYTES;
            if (count < 0 || count > input.available() / minimumRowBytes)
                throw new IOException("Invalid frame journal assessment count");
            var result = new ArrayList<RadarBackgroundModel.Assessment>(count);
            for (int i = 0; i < count; i++) {
                result.add(new RadarBackgroundModel.Assessment(input.readInt(), input.readDouble(),
                        input.readUTF(), input.readDouble(), input.readDouble()));
            }
            if (input.available() != 0) throw new IOException("Trailing frame journal assessment bytes");
            return result;
        }
    }

    public record EncodedFrame(JsonNode metadata, String journal) {}

    public static EncodedFrame unpack(ObjectMapper mapper, String value) throws IOException {
        return new Decoder(mapper).unpack(value);
    }

    public static final class Decoder {
        private final ObjectMapper mapper;
        private final ObjectWriter assessmentWriter;
        private final ObjectWriter clusterWriter;
        private String previousAssessmentBody;
        private String previousAssessmentJson;
        private String previousRadarBody, previousRadarJson;
        private String previousShadowBody, previousShadowJson;

        public Decoder(ObjectMapper mapper) {
            this.mapper = mapper;
            var fastDoubleWriter = StreamWriteFeature.USE_FAST_DOUBLE_WRITER.mappedFeature();
            assessmentWriter = mapper.writer().with(fastDoubleWriter);
            clusterWriter = mapper.copy().addMixIn(RadarBoxClusterer.Cluster.class, WireCluster.class)
                    .writer().with(fastDoubleWriter);
        }

        public EncodedFrame unpack(String value) throws IOException {
            int separator = value.indexOf('\n');
            if (separator < 2 || value.charAt(separator - 1) != '}' || value.charAt(0) != '{')
                throw new IOException("Invalid encoded frame journal");
            var body = mapper.readTree(value.substring(0, separator));
            String wire = WireTimingFields.microsecondFields(body.deepCopy()).toString();
            if (value.startsWith(PACKED_RADAR, separator + 1)) {
                String diagnostics = unpackRadar(value, separator + 1 + PACKED_RADAR.length());
                return new EncodedFrame(body, wire.substring(0, wire.length() - 1) + "," + diagnostics + "}");
            }
            int assessmentOffset = value.indexOf('\n', separator + 1);
            String diagnostics = assessmentOffset < 0 ? value.substring(separator + 1)
                    : value.substring(separator + 1, assessmentOffset)
                        + ",\"radarPointAssessments\":" + assessments(value.substring(assessmentOffset + 1));
            return new EncodedFrame(body, wire.substring(0, wire.length() - 1) + "," + diagnostics + "}");
        }

        private String unpackRadar(String value, int start) throws IOException {
            int radarEnd = value.indexOf('\n', start);
            int shadowEnd = radarEnd < 0 ? -1 : value.indexOf('\n', radarEnd + 1);
            if (shadowEnd < 0) throw new IOException("Incomplete packed radar journal");
            String radar = value.substring(start, radarEnd);
            if (!radar.equals(previousRadarBody)) {
                previousRadarJson = clusterWriter.writeValueAsString(RadarClusterJournal.decode(radar));
                previousRadarBody = radar;
            }
            String shadow = value.substring(radarEnd + 1, shadowEnd);
            String shadowJson = previousRadarJson;
            if (!shadow.isEmpty()) {
                if (!shadow.equals(previousShadowBody)) {
                    previousShadowJson = clusterWriter.writeValueAsString(RadarClusterJournal.decode(shadow));
                    previousShadowBody = shadow;
                }
                shadowJson = previousShadowJson;
            }
            return "\"radarClusters\":" + previousRadarJson + ",\"shadowRadarClusters\":" + shadowJson
                    + ",\"radarPointAssessments\":" + assessments(value.substring(shadowEnd + 1));
        }

        private String assessments(String body) throws IOException {
            if (!body.equals(previousAssessmentBody)) {
                previousAssessmentJson = assessmentWriter.writeValueAsString(decodeAssessments(body));
                previousAssessmentBody = body;
            }
            return previousAssessmentJson;
        }
    }
}
