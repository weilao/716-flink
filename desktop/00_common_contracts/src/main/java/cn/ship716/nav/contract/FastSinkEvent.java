package cn.ship716.nav.contract;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

/** Fast output envelope. */

@JsonIgnoreProperties(ignoreUnknown=true)

public record FastSinkEvent(String type,String scenarioId,String runId,String targetId,long eventTimeUs,long emittedAtUs,AlertState alert,TrackState track,int schemaVersion,String canonicalEntityId,long entityVersion,RevisionReceipt revisionReceipt,EntityIdentity.IdentityChange identityChange,String reviewStatus) { public FastSinkEvent { if(!"urgent_alert".equals(type))throw new IllegalArgumentException("Fast sink type must be urgent_alert"); } public FastSinkEvent(String a,String b,String c,String d,long e,long f,AlertState g,TrackState h){this(a,b,c,d,e,f,g,h,1,null,0,null,null,null);} }

