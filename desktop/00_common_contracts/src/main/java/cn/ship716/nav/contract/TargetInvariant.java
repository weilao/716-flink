package cn.ship716.nav.contract;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.*;

/** Stable fragment bindings and operation-specific read/write versions captured by review. */
public record TargetInvariant(List<Binding> candidates, Long startUs, Long endUs, String evidenceDigest,
                              Map<String, Long> readVersions, Map<String, Long> writeVersions) implements Serializable {
    public record Binding(String targetId, String trackletId, long trackletVersion,
                          String canonicalEntityId, EntityIdentity.TrackPhase phase) implements Serializable {}

    public TargetInvariant {
        candidates = candidates == null ? List.of() : candidates.stream().distinct()
                .sorted(Comparator.comparing(Binding::targetId)).toList();
        readVersions = readVersions == null ? Map.of() : Map.copyOf(readVersions);
        writeVersions = writeVersions == null ? Map.of() : Map.copyOf(writeVersions);
    }

    public static String digest(Collection<String> references) {
        try {
            var sha = MessageDigest.getInstance("SHA-256");
            for (String reference : new TreeSet<>(references)) {
                byte[] bytes = reference.getBytes(StandardCharsets.UTF_8);
                sha.update(java.nio.ByteBuffer.allocate(4).putInt(bytes.length).array());
                sha.update(bytes);
            }
            return HexFormat.of().formatHex(sha.digest());
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }
}
