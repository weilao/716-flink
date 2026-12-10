package cn.ship716.nav.contract;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

/** Slow output envelope. */

@JsonIgnoreProperties(ignoreUnknown=true)

public record SlowSinkEvent(String type,String scenarioId,String runId,String targetId,long eventTimeUs,long emittedAtUs,AlertState alert,TrackState track,AnomalyEvent anomaly,int schemaVersion,String canonicalEntityId,long entityVersion,RevisionReceipt revisionReceipt,EntityIdentity.IdentityChange identityChange,String reviewStatus,DecisionAuditEvent decisionAudit,CommitMetadata commit) {
 public record CommitMetadata(long sequence, java.util.List<AlertState> riskAliases) {
     public CommitMetadata { riskAliases = java.util.List.copyOf(riskAliases); }
 }
 public SlowSinkEvent(String type,String scenarioId,String runId,String targetId,long eventTimeUs,long emittedAtUs,AlertState alert,TrackState track,AnomalyEvent anomaly,int schemaVersion,String canonicalEntityId,long entityVersion,RevisionReceipt revisionReceipt,EntityIdentity.IdentityChange identityChange,String reviewStatus,DecisionAuditEvent decisionAudit) {
     this(type,scenarioId,runId,targetId,eventTimeUs,emittedAtUs,alert,track,anomaly,schemaVersion,canonicalEntityId,entityVersion,revisionReceipt,identityChange,reviewStatus,decisionAudit,null);
 }

 public SlowSinkEvent(String type,String scenarioId,String runId,String targetId,long eventTimeUs,long emittedAtUs,AlertState alert,TrackState track,AnomalyEvent anomaly,int schemaVersion,String canonicalEntityId,long entityVersion,RevisionReceipt revisionReceipt,EntityIdentity.IdentityChange identityChange,String reviewStatus) {
     this(type, scenarioId, runId, targetId, eventTimeUs, emittedAtUs, alert, track, anomaly, schemaVersion, canonicalEntityId, entityVersion, revisionReceipt, identityChange, reviewStatus, null);
 }
 public SlowSinkEvent { if(!"alert_update".equals(type)&&!"track_update".equals(type))throw new IllegalArgumentException("Unsupported slow sink type: "+type); } public SlowSinkEvent(String a,String b,String c,String d,long e,long f,AlertState g,TrackState h,AnomalyEvent i){this(a,b,c,d,e,f,g,h,i,1,null,0,null,null,null);} }

