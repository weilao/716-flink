package cn.ship716.nav.contract;

import java.io.Serializable;
import java.util.*;

/** Append-only decision trace; each record describes one gate or outcome. */
public record DecisionAuditEvent(String stage, String outcome, String reasonCode, String field,
                                 String targetId, String revisionId, List<String> candidates,
                                 Map<String, Long> observedVersions, Map<String, Long> committedVersions,
                                 String policyVersion) implements Serializable {
    public DecisionAuditEvent {
        candidates = candidates == null ? List.of() : List.copyOf(candidates);
        observedVersions = observedVersions == null ? Map.of() : Map.copyOf(observedVersions);
        committedVersions = committedVersions == null ? Map.of() : Map.copyOf(committedVersions);
    }
}
