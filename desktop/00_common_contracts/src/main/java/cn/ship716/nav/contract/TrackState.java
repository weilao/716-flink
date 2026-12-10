package cn.ship716.nav.contract;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties; import java.io.Serializable;

/** Tracklet projection. event times are microseconds; ranges metres and velocities metres/second. */

@JsonIgnoreProperties(ignoreUnknown=true)

public record TrackState(String scenarioId,String runId,String targetId,long eventTimeUs,double centerX,double centerY,double width,double height,double velocityX,double velocityY,Double rangeM,Double radialVelocityMps,int age,int missedFrames,String clipId,String canonicalTrackId,long revision,Long radarSweepTimeUs,String canonicalEntityId,long entityVersion,EntityIdentity.TrackPhase trackPhase,ModalityState modalityState,Double rangeUncertaintyM,Long lastVisionUs,Long lastRadarUs,TrackletIdentity trackletIdentity,Long operatorNumber) implements Serializable {

 public TrackState { canonicalTrackId=canonicalTrackId==null?targetId:canonicalTrackId; trackPhase=trackPhase==null?EntityIdentity.TrackPhase.TENTATIVE:trackPhase; modalityState=modalityState==null?ModalityState.UNKNOWN:modalityState; }

 /** Null denotes old snapshots; zero denotes an explicitly unnumbered observation. */
 public TrackState(String scenarioId,String runId,String targetId,long eventTimeUs,double centerX,double centerY,double width,double height,double velocityX,double velocityY,Double rangeM,Double radialVelocityMps,int age,int missedFrames,String clipId,String canonicalTrackId,long revision,Long radarSweepTimeUs,String canonicalEntityId,long entityVersion,EntityIdentity.TrackPhase trackPhase,ModalityState modalityState,Double rangeUncertaintyM,Long lastVisionUs,Long lastRadarUs,TrackletIdentity trackletIdentity) {
     this(scenarioId, runId, targetId, eventTimeUs, centerX, centerY, width, height, velocityX, velocityY,
             rangeM, radialVelocityMps, age, missedFrames, clipId, canonicalTrackId, revision, radarSweepTimeUs,
             canonicalEntityId, entityVersion, trackPhase, modalityState, rangeUncertaintyM, lastVisionUs,
             lastRadarUs, trackletIdentity, null);
 }

 public TrackState(String scenarioId,String runId,String targetId,long eventTimeUs,double centerX,double centerY,double width,double height,double velocityX,double velocityY,Double rangeM,Double radialVelocityMps,int age,int missedFrames,String clipId,String canonicalTrackId,long revision,Long radarSweepTimeUs,String canonicalEntityId,long entityVersion,EntityIdentity.TrackPhase trackPhase,ModalityState modalityState,Double rangeUncertaintyM,Long lastVisionUs,Long lastRadarUs) {
     this(scenarioId, runId, targetId, eventTimeUs, centerX, centerY, width, height, velocityX, velocityY, rangeM, radialVelocityMps, age, missedFrames, clipId, canonicalTrackId, revision, radarSweepTimeUs, canonicalEntityId, entityVersion, trackPhase, modalityState, rangeUncertaintyM, lastVisionUs, lastRadarUs, null);
 }

 public TrackState(String a,String b,String c,long d,double e,double f,double g,double h,double i,double j,Double k,Double l,int m,int n,String o,String q,long r,Long s){this(a,b,c,d,e,f,g,h,i,j,k,l,m,n,o,q,r,s,null,0,EntityIdentity.TrackPhase.TENTATIVE,ModalityState.UNKNOWN,null,null,s);}

 public TrackState(String a,String b,String c,long d,double e,double f,double g,double h,double i,double j,Double k,Double l,int m,int n){this(a,b,c,d,e,f,g,h,i,j,k,l,m,n,null,c,0,null);}

}

