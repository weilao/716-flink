package cn.ship716.nav.contract;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

/** Alert snapshot; event time and radar time are microseconds, range and uncertainty metres. */

@JsonIgnoreProperties(ignoreUnknown=true)

public record AlertState(String scenarioId,String runId,String targetId,long eventTimeUs,boolean active,Double rangeM,String reason,long version,String alertId,String clipId,String canonicalTrackId,Long radarSweepTimeUs,String canonicalEntityId,long entityVersion,ModalityState.AlertQuality alertQuality,ModalityState.AlertTransition transition,Double rangeUncertaintyM, int schemaVersion, ModalityState modalityState, EntityIdentity.IdentityChange identityChange) {

 public AlertState { canonicalTrackId=canonicalTrackId==null?targetId:canonicalTrackId; alertQuality=alertQuality==null?ModalityState.AlertQuality.UNKNOWN:alertQuality; transition=transition==null?(active?ModalityState.AlertTransition.ACTIVE:ModalityState.AlertTransition.CLEARED):transition; }

 public AlertState(String a,String b,String c,long d,boolean e,Double f,String g,long h,String i,String j,String k,Long l,String m,long n,ModalityState.AlertQuality o,ModalityState.AlertTransition q,Double r){this(a,b,c,d,e,f,g,h,i,j,k,l,m,n,o,q,r,1,null,null);}

 public AlertState(String a,String b,String c,long d,boolean e,Double f,String g,long h,String i,String j,String k,Long l){this(a,b,c,d,e,f,g,h,i,j,k,l,null,0,ModalityState.AlertQuality.UNKNOWN,e?ModalityState.AlertTransition.ACTIVE:ModalityState.AlertTransition.CLEARED,null);}

 public AlertState(String a,String b,String c,long d,boolean e,Double f,String g,long h){this(a,b,c,d,e,f,g,h,null,null,c,null);}

    @com.fasterxml.jackson.annotation.JsonProperty("riskEpisodeId")
    public String riskEpisodeId() { return alertId; }
}

