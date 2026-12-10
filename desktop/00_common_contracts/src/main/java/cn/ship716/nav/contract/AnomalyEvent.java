package cn.ship716.nav.contract;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties; import java.io.Serializable; import java.util.*;

/** Windowed cross-modal anomaly with evidence-preserving radar summaries. Times are microseconds. */

@JsonIgnoreProperties(ignoreUnknown=true)

public record AnomalyEvent(String scenarioId,String runId,String targetId,long eventTimeUs,Type type,String detail,String clipId,Long radarSweepTimeUs,String candidateTrackId,Long expectedVersion,Long candidateVersion,RadarSweepEvent radarSweep,String windowId,Long windowStartUs,Long windowEndUs,EvidenceWindowSummary evidenceSummary,UnassociatedRadarSummary unassociatedRadarSummary,String canonicalEntityId,String policyVersion) implements Serializable {

 public enum Type { MISSING_EVIDENCE,LATE_RADAR,OCCLUSION_RELINK,BOTH_SUPPORTED,VISION_ONLY,RADAR_ONLY,NEITHER_SUPPORTED,LEGACY; @com.fasterxml.jackson.annotation.JsonCreator public static Type fromJson(String value) { if (value == null) return LEGACY; try { return valueOf(value.trim().toUpperCase(java.util.Locale.ROOT)); } catch (IllegalArgumentException ex) { return LEGACY; } } }

 public record EvidenceWindowSummary(Long startUs,Long endUs,int visionObservationCount,int radarSweepCount,String visionStatus,String radarStatus) implements Serializable {}

 public record UnassociatedRadarSummary(Long sweepTimeUs,Long intervalStartUs,Long intervalEndUs,Double bearingStartDeg,Double bearingEndDeg,Double rangeMinM,Double rangeMaxM,Double radialVelocityMinMps,Double radialVelocityMaxMps,Double quality,List<Integer> candidateIndices,List<String> rawRefs,boolean truncated,boolean downsampled) implements Serializable { public UnassociatedRadarSummary { candidateIndices=candidateIndices==null?List.of():List.copyOf(candidateIndices);rawRefs=rawRefs==null?List.of():List.copyOf(rawRefs); } }

 public AnomalyEvent(String a,String b,String c,long d,Type e,String f,String g,Long h,String i,Long j,Long k,RadarSweepEvent l){this(a,b,c,d,e,f,g,h,i,j,k,l,null,null,null,null,null,null,null);}

 public AnomalyEvent(String a,String b,String c,long d,Type e,String f){this(a,b,c,d,e,f,null,null,null,null,null,null);}

}



