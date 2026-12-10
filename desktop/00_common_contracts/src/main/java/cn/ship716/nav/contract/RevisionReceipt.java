package cn.ship716.nav.contract;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties; import java.util.*;

/** Immutable command outcome and audit version transition. */

@JsonIgnoreProperties(ignoreUnknown=true)

public record RevisionReceipt(String scenarioId,String runId,String clipId,String commandId,String targetId,long eventTimeUs,long emittedAtUs,String status,String reason,Long version,String revisionId,RevisionCommand.RevisionScope scope,List<String> canonicalEntityIds,Map<String,Long> beforeVersions,Map<String,Long> afterVersions,String decisionRef,String rollbackOf,boolean finalized,DecisionAuditEvent decisionAudit) implements java.io.Serializable {
 public RevisionReceipt(String scenarioId,String runId,String clipId,String commandId,String targetId,long eventTimeUs,long emittedAtUs,String status,String reason,Long version,String revisionId,RevisionCommand.RevisionScope scope,List<String> canonicalEntityIds,Map<String,Long> beforeVersions,Map<String,Long> afterVersions,String decisionRef,String rollbackOf,boolean finalized) {
     this(scenarioId, runId, clipId, commandId, targetId, eventTimeUs, emittedAtUs, status, reason, version, revisionId, scope, canonicalEntityIds, beforeVersions, afterVersions, decisionRef, rollbackOf, finalized, null);
 }
 public RevisionReceipt withDecisionAudit(DecisionAuditEvent audit) {
     return new RevisionReceipt(scenarioId, runId, clipId, commandId, targetId, eventTimeUs, emittedAtUs,
             status, reason, version, revisionId, scope, canonicalEntityIds, beforeVersions, afterVersions,
             decisionRef, rollbackOf, finalized, audit);
 }
 public static final String WAITING="waiting",APPLIED="applied",REJECTED="rejected",EXPIRED="expired",ROLLED_BACK="rolled_back"; public RevisionReceipt { canonicalEntityIds=canonicalEntityIds==null?List.of():List.copyOf(canonicalEntityIds);beforeVersions=beforeVersions==null?Map.of():Map.copyOf(beforeVersions);afterVersions=afterVersions==null?Map.of():Map.copyOf(afterVersions); } public RevisionReceipt(String a,String b,String c,String d,String e,long f,long g,String h,String i,Long j){this(a,b,c,d,e,f,g,h,i,j,null,null,List.of(),Map.of(),Map.of(),null,null,false);} }

