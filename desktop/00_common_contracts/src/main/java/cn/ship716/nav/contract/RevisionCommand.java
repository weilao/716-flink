package cn.ship716.nav.contract;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties; import java.io.Serializable; import java.util.*; import com.fasterxml.jackson.databind.ObjectMapper; import com.fasterxml.jackson.databind.JsonNode; import java.security.*; import java.nio.charset.StandardCharsets;

/** Version-checked, idempotent review command. All command timestamps are event-time microseconds. */

@JsonIgnoreProperties(ignoreUnknown=true)

public record RevisionCommand(String scenarioId,String runId,String targetId,long expectedVersion,long eventTimeUs,String operation,String evidenceRef,String clipId,String commandId,String canonicalTrackId,Long expectedCanonicalVersion,String candidateTrackId,AnomalyEvent sourceAnomaly,String revisionId,RevisionScope scope,Long issuedAtUs,Long expiresAtUs,Double confidence,Map<String,Long> expectedEntityVersions,JsonNode payload,List<String> evidenceRefs,String policyVersion,String rollbackOf,TargetInvariant targetInvariant) implements Serializable {
 public RevisionCommand(String scenarioId,String runId,String targetId,long expectedVersion,long eventTimeUs,String operation,String evidenceRef,String clipId,String commandId,String canonicalTrackId,Long expectedCanonicalVersion,String candidateTrackId,AnomalyEvent sourceAnomaly,String revisionId,RevisionScope scope,Long issuedAtUs,Long expiresAtUs,Double confidence,Map<String,Long> expectedEntityVersions,JsonNode payload,List<String> evidenceRefs,String policyVersion,String rollbackOf) {
     this(scenarioId, runId, targetId, expectedVersion, eventTimeUs, operation, evidenceRef, clipId, commandId, canonicalTrackId, expectedCanonicalVersion, candidateTrackId, sourceAnomaly, revisionId, scope, issuedAtUs, expiresAtUs, confidence, expectedEntityVersions, payload, evidenceRefs, policyVersion, rollbackOf, null);
 }


 public static final String MERGE_ENTITY="MERGE_ENTITY",SPLIT_ENTITY="SPLIT_ENTITY",REJECT_FALSE_TRACK="REJECT_FALSE_TRACK",SET_MODALITY_TRUST="SET_MODALITY_TRUST",BLIND_ZONE_ASSESS="BLIND_ZONE_ASSESS"; public record RevisionScope(String kind,List<String> canonicalEntityIds,List<String> trackletIds,Long startUs,Long endUs) implements Serializable { public RevisionScope {canonicalEntityIds=canonicalEntityIds==null?List.of():List.copyOf(canonicalEntityIds);trackletIds=trackletIds==null?List.of():List.copyOf(trackletIds);} }

 public RevisionCommand {expectedEntityVersions=expectedEntityVersions==null?Map.of():Map.copyOf(expectedEntityVersions);evidenceRefs=evidenceRefs==null?List.of():List.copyOf(evidenceRefs);}

 public RevisionCommand(String a,String b,String c,long d,long e,String f,String g,String h,String i,String j,Long k,String l,AnomalyEvent m){this(a,b,c,d,e,f,g,h,i,j,k,l,m,null,null,null,null,null,Map.of(),null,g==null?List.of():List.of(g),null,null);}

 public RevisionCommand(String a,String b,String c,long d,long e,String f,String g,String h,String i,String j,Long k){this(a,b,c,d,e,f,g,h,i,j,k,null,null);}

 public RevisionCommand(String a,String b,String c,long d,long e,String f,String g){this(a,b,c,d,e,f,g,null,null,null,null);}

 public RevisionCommand withExpiresAtUs(long deadlineUs) {
     return new RevisionCommand(scenarioId, runId, targetId, expectedVersion, eventTimeUs, operation, evidenceRef,
             clipId, commandId, canonicalTrackId, expectedCanonicalVersion, candidateTrackId, sourceAnomaly,
             revisionId, scope, issuedAtUs, deadlineUs, confidence, expectedEntityVersions, payload, evidenceRefs,
             policyVersion, rollbackOf, targetInvariant);
 }
 public RevisionCommand withTargetInvariant(TargetInvariant invariant) {
     return new RevisionCommand(scenarioId, runId, targetId, expectedVersion, eventTimeUs, operation, evidenceRef,
             clipId, commandId, canonicalTrackId, expectedCanonicalVersion, candidateTrackId, sourceAnomaly,
             revisionId, scope, issuedAtUs, expiresAtUs, confidence, expectedEntityVersions, payload,
             evidenceRefs, policyVersion, rollbackOf, invariant);
 }
 public String payloadHash(){try{byte[] bytes=(payload==null?"null":payload.toString()).getBytes(StandardCharsets.UTF_8);return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));}catch(NoSuchAlgorithmException ex){throw new IllegalStateException(ex);}}

 public boolean samePayload(RevisionCommand other){return other!=null&&payloadHash().equals(other.payloadHash());}

}

