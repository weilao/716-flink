package cn.ship716.nav.contract;

import java.io.Serializable;

/** Identity belief is independent of whether this frame contains a measurement. */
public record EntityIdentityState(String canonicalEntityId, long entityVersion, EntityIdentity.TrackPhase phase,
                                  Double confidence, Long lastEvidenceTimeUs, String publicLabel) implements Serializable {
    public EntityIdentityState(String canonicalEntityId, long entityVersion, EntityIdentity.TrackPhase phase,
                               Double confidence, Long lastEvidenceTimeUs) {
        this(canonicalEntityId, entityVersion, phase, confidence, lastEvidenceTimeUs, null);
    }
    public EntityIdentityState { if (phase == null) phase = EntityIdentity.TrackPhase.LEGACY; }
}
