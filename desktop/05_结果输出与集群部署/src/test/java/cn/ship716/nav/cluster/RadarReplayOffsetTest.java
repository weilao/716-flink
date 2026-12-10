package cn.ship716.nav.cluster;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.Test;

import java.nio.ByteBuffer;

import static org.junit.Assert.*;

public final class RadarReplayOffsetTest {
    @Test
    public void indexesPayloadWithoutChangingMetadataAndAllowsLegacyFallback() throws Exception {
        String payload = "{\"sweep\":{\"clip\":\"水面\",\"points\":[{\"rangeM\":1.2}]}}";
        String body = "{\"sequence\":17,\"last_clip\":false,\"ordered_lane\":true,\"event\":" + payload + "}";
        var record = new ConsumerRecord<>(KafkaSupport.RADAR, 0, 7L, "scenario|run", body);
        assertNull(ClusterNavigationJob.indexedRadarEnvelope(record));

        var key = KafkaSupport.RADAR_EVENT_OFFSET;
        record.headers().add(key, ByteBuffer.allocate(Integer.BYTES).putInt(3).array());
        assertNull(ClusterNavigationJob.indexedRadarEnvelope(record));

        int eventOffset = body.indexOf(KafkaSupport.RADAR_EVENT_FIELD) + KafkaSupport.RADAR_EVENT_FIELD.length();
        record.headers().add(key, ByteBuffer.allocate(Integer.BYTES).putInt(eventOffset).array());
        var decoded = ClusterNavigationJob.indexedRadarEnvelope(record);
        assertEquals(17L, decoded.path("sequence").asLong());
        assertFalse(decoded.path("last_clip").asBoolean());
        assertTrue(decoded.path("ordered_lane").asBoolean());
        assertEquals(payload, decoded.path("radarPayload").asText());
    }
}