package cn.ship716.nav.contract;

import java.io.Serializable;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/** The finite, normalized terms that took part in association. Missing terms are omitted. */
public record AssociationExplanation(String method, Double normalizedCost, Map<String, Double> terms,
                                     String unmatchedReason, Long radarSweepTimeUs,
                                     Integer radarClusterIndex) implements Serializable {
    public AssociationExplanation {
        terms = terms == null ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(terms));
    }
}
