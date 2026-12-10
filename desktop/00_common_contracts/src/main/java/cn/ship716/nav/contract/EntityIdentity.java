package cn.ship716.nav.contract;



import java.io.Serializable;

import java.util.List;

import java.util.Objects;



/** Immutable persistent identity in a scenario/run domain. */

public record EntityIdentity(String scenarioId, String runId, String canonicalEntityId,

                             long entityVersion, TrackPhase trackPhase, String publicLabel) implements Serializable {

    public EntityIdentity(String scenarioId, String runId, String canonicalEntityId,
                          long entityVersion, TrackPhase trackPhase) {
        this(scenarioId, runId, canonicalEntityId, entityVersion, trackPhase, null);
    }

    public EntityIdentity {

        Objects.requireNonNull(scenarioId);

        Objects.requireNonNull(runId);

        Objects.requireNonNull(canonicalEntityId);

        Objects.requireNonNull(trackPhase);

        if (entityVersion < 0) throw new IllegalArgumentException("negative entityVersion");

    }



    /** Stable, collision-safe key for a run domain. */

    public static String isolationKey(String scenarioId, String runId) {

        Objects.requireNonNull(scenarioId);

        Objects.requireNonNull(runId);

        return scenarioId.length() + ":" + scenarioId + runId.length() + ":" + runId;

    }



    public String isolationKey() { return isolationKey(scenarioId, runId); }



    public enum TrackPhase {

        TENTATIVE, CONFIRMED, RETIRED, SUPPRESSED, LEGACY;

        @com.fasterxml.jackson.annotation.JsonCreator

        public static TrackPhase fromJson(String value) {

            if (value == null) return LEGACY;

            try { return valueOf(value.trim().toUpperCase(java.util.Locale.ROOT)); }

            catch (IllegalArgumentException ex) { return LEGACY; }

        }

    }



    /** Summarizes membership migration or identity-graph changes for output envelopes. */

    public record IdentityChange(String operation, String scenarioId, String runId,

                                 String survivorEntityId, String otherEntityId,

                                 List<String> memberTrackletIds, String summary) implements Serializable {

        public IdentityChange {

            Objects.requireNonNull(operation);

            Objects.requireNonNull(scenarioId);

            Objects.requireNonNull(runId);

            memberTrackletIds = memberTrackletIds == null ? List.of() : List.copyOf(memberTrackletIds);

        }

    }

}

