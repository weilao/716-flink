package cn.ship716.nav.contract;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.ArrayList;
import java.util.Locale;

/** Normalizes numeric timing fields at the Kafka journal boundary. */
public final class WireTimingFields {
    private WireTimingFields() {}

    public static JsonNode microsecondFields(JsonNode node) {
        if (node.isArray()) node.forEach(WireTimingFields::microsecondFields);
        if (node instanceof ObjectNode object) {
            var keys = new ArrayList<String>();
            object.fieldNames().forEachRemaining(keys::add);
            for (String key : keys) {
                var value = microsecondFields(object.get(key));
                if (key.endsWith("Us")) object.set(snake(key), object.remove(key));
                else if (key.endsWith("Ms") && value.isNumber()) {
                    object.remove(key);
                    object.put(snake(key.substring(0, key.length() - 2)) + "_us", Math.round(value.asDouble() * 1000));
                }
            }
        }
        return node;
    }

    private static final java.util.regex.Pattern WORD_BOUNDARY = java.util.regex.Pattern.compile("([a-z0-9])([A-Z])");

    private static String snake(String key) {
        return WORD_BOUNDARY.matcher(key).replaceAll("$1_$2").toLowerCase(Locale.ROOT);
    }
}
