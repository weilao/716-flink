package cn.ship716.nav.agent;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.flink.agents.api.Event;

import java.util.Map;
import java.util.UUID;

/** Routes a late radar review using the serialized input envelope body. */
public final class LateRadarEvent extends Event {
    public static final String TYPE = "navigation.LATE_RADAR";

    public LateRadarEvent(String body) {
        super(TYPE, Map.of("body", body));
    }

    @JsonCreator(mode = JsonCreator.Mode.PROPERTIES)
    private LateRadarEvent(
            @JsonProperty("id") UUID id,
            @JsonProperty("type") String type,
            @JsonProperty("attributes") Map<String, Object> attributes) {
        super(id, type, attributes);
    }
}
