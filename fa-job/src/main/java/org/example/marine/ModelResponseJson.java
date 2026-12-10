package org.example.marine;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import java.util.Set;

/** Accept JSON or one Markdown JSON fence, then enforce the phase's output contract. */
public final class ModelResponseJson {
    private static final ObjectMapper JSON = new ObjectMapper()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    private ModelResponseJson() {}

    public static JsonNode decode(String phase, String content, String snapshotJson) throws Exception {
        if (content == null) throw new IllegalArgumentException("empty model response");
        String value = content.strip();
        if (value.startsWith("```")) {
            int newline = value.indexOf('\n');
            if (newline < 0 || !value.endsWith("```"))
                throw new IllegalArgumentException("incomplete JSON code fence");
            String language = value.substring(3, newline).strip();
            if (!language.isEmpty() && !language.equalsIgnoreCase("json"))
                throw new IllegalArgumentException("unsupported code fence language");
            value = value.substring(newline + 1, value.length() - 3).strip();
        }
        JsonNode node = JSON.readTree(value);
        if (node == null || !node.isObject())
            throw new IllegalArgumentException("model response must be a JSON object");
        if ("assessment".equals(phase)) {
            requireEnum(node, "overall_risk", Set.of("low", "moderate", "high", "unknown"));
            requireEnum(node, "confidence", Set.of("low", "medium", "high"));
            requireArrays(node, "facts", "risk_factors", "evidence_gaps");
            JsonNode snapshot = JSON.readTree(snapshotJson);
            ArrayNode facts = (ArrayNode) node.get("facts");
            for (int i = 0; i < facts.size(); i++) {
                JsonNode entry = facts.get(i);
                if (entry.isTextual()) {
                    String pointer = entry.asText();
                    JsonNode original = resolvePointer(snapshot, pointer);
                    if (original == null) throw new IllegalArgumentException("fact path missing: " + pointer);
                    facts.set(i, JSON.createObjectNode().put("path", pointer).set("value", original));
                }
            }
            for (JsonNode fact : node.get("facts")) {
                if (!fact.isObject() || !fact.path("path").isTextual() || !fact.has("value"))
                    throw new IllegalArgumentException("each fact requires path and value");
                String path = fact.path("path").asText();
                JsonNode source = resolvePointer(snapshot, path);
                if (source == null || !source.equals(fact.get("value")))
                    throw new IllegalArgumentException("fact value does not match snapshot path " + path);
            }
        } else if ("advice".equals(phase)) {
            requireArrays(node, "actions", "watch_items", "limitations");
            for (JsonNode action : node.get("actions")) {
                if (!action.isObject()) throw new IllegalArgumentException("each action must be an object");
                for (String field : new String[]{"action", "target", "rationale", "condition"}) {
                    if (!action.path(field).isTextual() || action.path(field).asText().isBlank())
                        throw new IllegalArgumentException("action requires nonempty string " + field);
                }
            }
        } else throw new IllegalArgumentException("unknown model phase " + phase);
        return node;
    }

    private static JsonNode resolvePointer(JsonNode root, String pointer) {
        if (pointer.isEmpty()) return root;
        if (!pointer.startsWith("/")) return null;
        JsonNode current = root;
        for (String token : pointer.substring(1).split("/", -1)) {
            String key = token.replace("~1", "/").replace("~0", "~");
            if (current.isArray()) {
                try { current = current.get(Integer.parseInt(key)); }
                catch (NumberFormatException e) { return null; }
            } else current = current.get(key);
            if (current == null) return null;
        }
        return current;
    }

    private static void requireArrays(JsonNode node, String... fields) {
        for (String field : fields)
            if (!node.path(field).isArray())
                throw new IllegalArgumentException("requires array " + field);
    }

    private static void requireEnum(JsonNode node, String field, Set<String> allowed) {
        if (!node.path(field).isTextual() || !allowed.contains(node.path(field).asText()))
            throw new IllegalArgumentException("invalid " + field + "; allowed: " + allowed);
    }
}
