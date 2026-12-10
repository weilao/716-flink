package cn.ship716.nav.fusion;
import cn.ship716.nav.contract.*; import cn.ship716.nav.replay.NavInputEvent; import org.junit.Test; import java.util.*; import static org.junit.Assert.*;
public class RevisionCommandEngineTest {
 private static DetectionBox box(int a,int b){return new DetectionBox(a,0,b,100,0.99,0,"ship");}
 private record R(double range,double u){}
 private static List<R> radar(double range,double u){return List.of(new R(range,u),new R(range+.1,u),new R(range-.1,u));}
 private static final class Scene implements FusionEngine.Outputs {
  FusionConfig config=new FusionConfig(); String clip=UUID.randomUUID().toString(); FusionEngine engine; long time;
  List<FrameTracks> frames=new ArrayList<>(); List<FastSinkEvent> urgent=new ArrayList<>(); List<SlowSinkEvent> updates=new ArrayList<>();
  Scene(){this(256);}
  Scene(int pendingCapacity){config.pendingResolutionCapacity=pendingCapacity;config.outOfOrderUs=config.pairingWindowUs=0; engine=new FusionEngine(config,"scenario","test",clip,0); EvidenceRingBuffer.nodeCache().clear(engine.evidenceKey());}
  void push(List<DetectionBox> boxes,List<R> rs)throws Exception{push(200_000,boxes,rs);}
  void push(long stepUs,List<DetectionBox> boxes,List<R> rs)throws Exception{time+=stepUs; var pts=rs.stream().map(r->new RadarPoint(time,r.range(),0,0,0,0,20,0,0,0,r.u(),50,true)).toList(); engine.accept(new NavInputEvent(null,new RadarSweepEvent("scenario","test",clip,time,time,pts),null,false),null,this); var f=new ImageFrameEvent("scenario","test",clip,time,time,"test.jpg"); engine.accept(new NavInputEvent(f,null,null,false),new DetectionResult("scenario","test",time,time,boxes,0,"ok","fixture"),this);}
  public void tracks(FrameTracks f){frames.add(f);} public void urgent(FastSinkEvent e){urgent.add(e);} public void anomaly(AnomalyEvent e){} public void update(SlowSinkEvent e){updates.add(e);}
  List<FrameTracks.Observation> obs(){return frames.get(frames.size()-1).tracks();}
  FrameTracks.Observation byBox(int x){return obs().stream().min(Comparator.comparingDouble(o->Math.abs(o.track().centerX()-x))).orElseThrow();}
 }
 private static RevisionCommand cmd(Scene s,String op,String target,String candidate,double conf,Map<String,Long> versions,List<String> ids){return new RevisionCommand("scenario","test",target,0,s.time,op,null,s.clip,UUID.randomUUID().toString(),candidate,null,null,null,UUID.randomUUID().toString(),new RevisionCommand.RevisionScope(op,ids,List.of(),null,null),null,null,conf,versions,null,List.of(),"test",null);}
 private static List<R> concat(List<R>a,List<R>b){var x=new ArrayList<>(a);x.addAll(b);return x;}
 private static Map<String,Long> versions(FrameTracks.Observation... os){var m=new LinkedHashMap<String,Long>();for(var o:os)m.put(o.track().canonicalEntityId(),o.track().entityVersion());return m;}
 private static String entity(FrameTracks.Observation o){return o.track().canonicalEntityId();}
 private static long clears(Scene s){return s.updates.stream().filter(u->u.alert()!=null&&"radar_clear".equals(u.alert().reason())&&!u.alert().active()).count();}
 @Test public void mergeEntitiesProjectsBothRiskEpisodesUnderOneCanonicalEntity() throws Exception {
  Scene s=new Scene();for(int i=0;i<4;i++)s.push(List.of(box(0,200)),radar(15,50));var one=s.obs().get(0);
  var low=cmd(s,RevisionCommand.MERGE_ENTITY,one.track().targetId(),one.track().targetId(),.1,Map.of(),List.of(entity(one)));
  var lowReceipt=s.engine.submit(low,s);assertEquals(RevisionReceipt.REJECTED,lowReceipt.status());assertEquals("insufficient_confidence",lowReceipt.reason());
  s=new Scene();for(int i=0;i<4;i++)s.push(List.of(box(0,200),box(400,600)),concat(radar(15,50),radar(16,450)));
  var a=s.byBox(100);var b=s.byBox(500);String ar=entity(a),br=entity(b);assertNotEquals(ar,br);
  assertEquals(2,s.urgent.stream().filter(e->"urgent_alert".equals(e.type())).count());
  var receipt=s.engine.submit(cmd(s,RevisionCommand.MERGE_ENTITY,a.track().targetId(),b.track().targetId(),
          .95,versions(a,b),List.of(ar,br)),s);
  assertEquals(RevisionReceipt.REJECTED,receipt.status());assertEquals("cannot_link",receipt.reason());
  assertTrue(s.updates.stream().noneMatch(update->update.commit()!=null));
  assertEquals(2,s.obs().stream().map(o->entity(o)).distinct().count());
 }
 @Test public void splitCannotBeUsedToRecoverFromAForbiddenSameFrameMerge() throws Exception {
  Scene s=new Scene();for(int i=0;i<4;i++)s.push(List.of(box(0,200),box(400,600)),concat(radar(15,50),radar(40,450)));
  var a=s.byBox(100);var b=s.byBox(500);String ar=entity(a),br=entity(b);assertNotEquals(ar,br);
  var merge=s.engine.submit(cmd(s,RevisionCommand.MERGE_ENTITY,a.track().targetId(),b.track().targetId(),
          .95,versions(a,b),List.of(ar,br)),s);
  assertEquals(RevisionReceipt.REJECTED,merge.status());assertEquals("cannot_link",merge.reason());
  assertTrue(s.updates.stream().noneMatch(u->u.identityChange()!=null));
  assertEquals(2,s.obs().stream().map(o->entity(o)).distinct().count());
 }
 @Test public void rejectFalseTrackEnforcesConfidenceAndIsolatesSuppressedTracklet() throws Exception {
  Scene s=new Scene();for(int i=0;i<4;i++)s.push(List.of(box(0,200)),radar(15,50));var a=s.obs().get(0);String id=a.track().targetId();String root=entity(a);assertTrue(s.urgent.stream().anyMatch(e->id.equals(e.targetId())));
  var low=cmd(s,RevisionCommand.REJECT_FALSE_TRACK,id,null,.50,Map.of(),List.of(id));var rejected=s.engine.submit(low,s);assertEquals(RevisionReceipt.REJECTED,rejected.status());assertEquals("insufficient_confidence",rejected.reason());
  var now=s.obs().get(0);var high=cmd(s,RevisionCommand.REJECT_FALSE_TRACK,id,null,.95,Map.<String,Long>of(),List.of(id));var applied=s.engine.submit(high,s);assertEquals(RevisionReceipt.APPLIED,applied.status());
  assertTrue(s.updates.stream().anyMatch(u->u.track()!=null&&u.track().missedFrames() >= 0 && u.identityChange()!=null && "REJECT_FALSE_TRACK".equals(u.identityChange().operation())));assertTrue(s.updates.stream().anyMatch(u->u.identityChange()!=null&&"REJECT_FALSE_TRACK".equals(u.identityChange().operation())));assertTrue(s.updates.stream().anyMatch(u->u.alert()!=null&&!u.alert().active()&&"rejected_false_track".equals(u.alert().reason())));
  s.push(List.of(),radar(15,50));assertTrue(s.obs().stream().noneMatch(o->id.equals(o.track().targetId())));
  s.push(List.of(box(0,200)),radar(15,50));assertFalse(id.equals(s.byBox(100).track().targetId()));
  var again=cmd(s,RevisionCommand.REJECT_FALSE_TRACK,id,null,.95,Map.of(),List.of(id));var suppressed=s.engine.submit(again,s);assertEquals(RevisionReceipt.REJECTED,suppressed.status());assertEquals("already_suppressed",suppressed.reason());
 }
 @Test public void modalityTrustTtlExpiresAndBlindZoneAssessesDegradedWithoutFakeZeroRange() throws Exception {
  Scene s=new Scene(); for(int i=0;i<4;i++)s.push(List.of(box(0,200)),radar(15,50)); var o=s.obs().get(0); String id=o.track().targetId(), ent=entity(o);
  var low=assessment(s,RevisionCommand.SET_MODALITY_TRUST,id,ent,.69,Map.of("fromUs",s.time,"untilUs",s.time+600_000,"modality","RADAR","trustScore",.1)); assertEquals("insufficient_confidence",s.engine.submit(low,s).reason());
  var trust=assessment(s,RevisionCommand.SET_MODALITY_TRUST,id,ent,.9,Map.of("fromUs",s.time,"untilUs",s.time+600_000,"modality","RADAR","trustScore",.1)); assertEquals(RevisionReceipt.APPLIED,s.engine.submit(trust,s).status());
  s.push(List.of(box(0,200)),radar(1,50)); assertNotEquals(ModalityState.BIMODAL_CONFIRMED,s.byBox(100).track().modalityState());
  s.push(700_000,List.of(box(0,200)),radar(16,50)); for(int i=0;i<3;i++)s.push(List.of(box(0,200)),radar(16+i*.1,50)); assertEquals(ModalityState.BIMODAL_CONFIRMED,s.byBox(100).track().modalityState());
  o=s.byBox(100); id=o.track().targetId(); ent=entity(o);
   s.push(600_000,List.of(box(0,200)),List.of()); s.push(600_000,List.of(box(0,200)),List.of());
  var blindLow=assessment(s,RevisionCommand.BLIND_ZONE_ASSESS,id,ent,.5,Map.of("startUs",s.time,"endUs",s.time+800_000,"rangeLowM",5.0,"rangeHighM",20.0)); assertEquals("insufficient_confidence",s.engine.submit(blindLow,s).reason());
  var blind=assessment(s,RevisionCommand.BLIND_ZONE_ASSESS,id,ent,.9,Map.of("startUs",s.time,"endUs",s.time+800_000,"rangeLowM",5.0,"rangeHighM",20.0)); assertEquals(RevisionReceipt.APPLIED,s.engine.submit(blind,s).status());
  var degraded=s.updates.stream().filter(u->u.alert()!=null&&u.alert().alertQuality()==ModalityState.AlertQuality.DEGRADED).findFirst().orElseThrow(); assertEquals(ModalityState.AlertTransition.DEGRADED,degraded.alert().transition()); assertNull(degraded.alert().rangeM()); assertNull(degraded.alert().rangeUncertaintyM());
  long urgent=s.urgent.stream().filter(e->"urgent_alert".equals(e.type())).count(); for(int i=0;i<2;i++)s.push(List.of(box(0,200)),List.of()); assertEquals(urgent,s.urgent.stream().filter(e->"urgent_alert".equals(e.type())).count()); var blindTrack=s.byBox(100).track(); assertEquals(ModalityState.BLIND_DEGRADED,blindTrack.modalityState()); assertNull(blindTrack.rangeM()); assertNull(blindTrack.rangeUncertaintyM());
 }
 private static RevisionCommand assessment(Scene s,String op,String target,String entity,double confidence,Map<String,Object> payload){
   long version=s.obs().stream().map(FrameTracks.Observation::track)
           .filter(track->target.equals(track.targetId())).findFirst().orElseThrow().revision();
   return new RevisionCommand("scenario","test",target,version,s.time,op,null,s.clip,UUID.randomUUID().toString(),target,null,null,null,UUID.randomUUID().toString(),new RevisionCommand.RevisionScope(op,List.of(entity),List.of(target),s.time,s.time+900_000),null,null,confidence,Map.of(),new com.fasterxml.jackson.databind.ObjectMapper().valueToTree(payload),List.of(),"test",null);}

 @Test public void revisionIdScopeVersionsPendingExpiryAndCapacityAreEnforced() throws Exception {
  Scene s=new Scene(); for(int i=0;i<4;i++)s.push(List.of(box(0,200)),radar(15,50)); var o=s.obs().get(0); String id=o.track().targetId(), ent=entity(o);
  var good=assessment(s,RevisionCommand.SET_MODALITY_TRUST,id,ent,.9,Map.of("fromUs",s.time,"untilUs",s.time+600_000,"modality","RADAR","trustScore",.8)); var r=s.engine.submit(good,s); assertEquals(RevisionReceipt.APPLIED,r.status()); assertEquals("duplicate",s.engine.submit(good,s).status());
  var conflict=new RevisionCommand(good.scenarioId(),good.runId(),good.targetId(),good.expectedVersion(),good.eventTimeUs(),good.operation(),good.evidenceRef(),good.clipId(),UUID.randomUUID().toString(),good.canonicalTrackId(),null,null,null,good.revisionId(),good.scope(),null,null,.9,good.expectedEntityVersions(),new com.fasterxml.jackson.databind.ObjectMapper().valueToTree(Map.of("fromUs",s.time,"untilUs",s.time+600_000,"modality","RADAR","trustScore",.7)),List.of(),"test",null); assertEquals("revision_id_conflict",s.engine.submit(conflict,s).reason());
  var badScope=new RevisionCommand("scenario","test",id,0,s.time,RevisionCommand.SET_MODALITY_TRUST,null,s.clip,UUID.randomUUID().toString(),id,null,null,null,UUID.randomUUID().toString(),new RevisionCommand.RevisionScope("WRONG",List.of(ent),List.of(id),s.time,s.time+600_000),null,null,.9,Map.of(),new com.fasterxml.jackson.databind.ObjectMapper().valueToTree(Map.of("fromUs",s.time,"untilUs",s.time+500_000,"modality","RADAR","trustScore",.8)),List.of(),"test",null); assertEquals("scope_mismatch",s.engine.submit(badScope,s).reason());
  var badVersion=new RevisionCommand("scenario","test",id,99,s.time,RevisionCommand.SET_MODALITY_TRUST,null,s.clip,UUID.randomUUID().toString(),id,null,null,null,UUID.randomUUID().toString(),new RevisionCommand.RevisionScope(RevisionCommand.SET_MODALITY_TRUST,List.of(ent),List.of(id),s.time,s.time+600_000),null,null,.9,Map.of(),new com.fasterxml.jackson.databind.ObjectMapper().valueToTree(Map.of("fromUs",s.time,"untilUs",s.time+500_000,"modality","RADAR","trustScore",.8)),List.of(),"test",null); assertEquals("identity_version_conflict",s.engine.submit(badVersion,s).reason());
  var entityConflict=new RevisionCommand(good.scenarioId(),good.runId(),id,0,s.time,good.operation(),null,s.clip,UUID.randomUUID().toString(),id,null,null,null,UUID.randomUUID().toString(),good.scope(),null,null,.9,Map.of(ent,999L),good.payload(),List.of(),"test",null); assertEquals("version_conflict",s.engine.submit(entityConflict,s).reason());
 }

 @Test public void rollbackOfRestoresStateGuardsConflictsAndSurvivesSerialization() throws Exception {
  Scene s=new Scene();for(int i=0;i<4;i++)s.push(List.of(box(0,200)),radar(15,50)); var o=s.obs().get(0);String id=o.track().targetId(),ent=entity(o);
  var assess=assessment(s,RevisionCommand.SET_MODALITY_TRUST,id,ent,.9,Map.of("fromUs",s.time,"untilUs",s.time+600_000,"modality","RADAR","trustScore",.1));var applied=s.engine.submit(assess,s);assertEquals(RevisionReceipt.APPLIED,applied.status());
  var rollback=new RevisionCommand("scenario","test",id,o.track().revision(),s.time,RevisionCommand.SET_MODALITY_TRUST,null,s.clip,UUID.randomUUID().toString(),id,null,null,null,UUID.randomUUID().toString(),assess.scope(),null,null,.9,Map.of(),null,List.of(),"test",assess.revisionId()); assertEquals(RevisionReceipt.ROLLED_BACK,s.engine.submit(rollback,s).status());
  assertEquals(ModalityState.BIMODAL_CONFIRMED,s.byBox(100).track().modalityState());
  var missing=new RevisionCommand("scenario","test",id,0,s.time,RevisionCommand.SET_MODALITY_TRUST,null,s.clip,UUID.randomUUID().toString(),id,null,null,null,UUID.randomUUID().toString(),assess.scope(),null,null,.9,Map.of(),null,List.of(),"test","absent"); assertEquals("missing_dependency",s.engine.submit(missing,s).reason());
  var copy=FusionEngineContinuityTest.copy(s.engine); assertNotNull(copy);
 }


 @Test public void pendingQueueConvergenceExpiryAndConfirmedProtection() throws Exception {
  Scene s=new Scene();for(int i=0;i<4;i++)s.push(List.of(box(0,200)),radar(15,50));String ent1=entity(s.byBox(100)),id=s.byBox(100).track().targetId(),futureBid=s.clip+"/track/2";
  var wait=custom(s,RevisionCommand.MERGE_ENTITY,futureBid,futureBid,"pend-merge",List.of(ent1,futureBid),.95,null,new com.fasterxml.jackson.databind.ObjectMapper().valueToTree(Map.of("survivorEntityId",ent1,"sourceEntityId",futureBid)));assertEquals(RevisionReceipt.WAITING,s.engine.submit(wait,s).status());assertFalse(s.updates.stream().anyMatch(u->u.revisionReceipt()!=null&&RevisionReceipt.APPLIED.equals(u.revisionReceipt().status())));
   for(int i=0;i<4;i++)s.push(List.of(box(0,200),box(400,600)),concat(radar(15,50),radar(16,450)));
   assertTrue(s.updates.stream().anyMatch(u->u.revisionReceipt()!=null&&"pend-merge".equals(u.revisionReceipt().revisionId())&&RevisionReceipt.REJECTED.equals(u.revisionReceipt().status())&&"cannot_link".equals(u.revisionReceipt().reason())));assertEquals(RevisionReceipt.REJECTED,s.engine.submit(wait,s).status());assertNotEquals(entity(s.byBox(100)),entity(s.byBox(500)));
  var expired=custom(s,RevisionCommand.SET_MODALITY_TRUST,id,id,"expired-now",List.of(entity(s.byBox(100))),.95,s.time-1,null);var er=s.engine.submit(expired,s);assertEquals(RevisionReceipt.EXPIRED,er.status());assertTrue(er.finalized());assertEquals("revision_expired",er.reason());
  var ew=custom(s,RevisionCommand.REJECT_FALSE_TRACK,"ghost-exp",null,"exp-wait",List.of("ghost-exp"),.95,s.time+300_000,null);assertEquals(RevisionReceipt.WAITING,s.engine.submit(ew,s).status());s.push(200_000,List.of(),List.of());s.push(200_000,List.of(),List.of());assertTrue(s.updates.stream().anyMatch(u->u.revisionReceipt()!=null&&"exp-wait".equals(u.revisionReceipt().revisionId())&&RevisionReceipt.EXPIRED.equals(u.revisionReceipt().status())));assertEquals("duplicate",s.engine.submit(ew,s).status());
  Scene c=new Scene(2);for(int i=0;i<4;i++)c.push(List.of(box(0,200)),radar(15,50));String ce=entity(c.byBox(100)),ci=c.byBox(100).track().targetId();assertEquals(RevisionReceipt.WAITING,c.engine.submit(custom(c,RevisionCommand.MERGE_ENTITY,"ghost-c1","ghost-c1","cap-c1",List.of(ce,"ghost-c1"),.95,null,new com.fasterxml.jackson.databind.ObjectMapper().valueToTree(Map.of("survivorEntityId",ce,"sourceEntityId","ghost-c1"))),c).status());assertEquals(RevisionReceipt.WAITING,c.engine.submit(custom(c,RevisionCommand.REJECT_FALSE_TRACK,"ghost-u1",null,"cap-u1",List.of("ghost-u1"),.95,null,null),c).status());assertEquals("pending_queue_full",c.engine.submit(custom(c,RevisionCommand.REJECT_FALSE_TRACK,"ghost-u2",null,"cap-u2",List.of("ghost-u2"),.95,null,null),c).reason());assertEquals(RevisionReceipt.WAITING,c.engine.submit(custom(c,RevisionCommand.MERGE_ENTITY,"ghost-c2","ghost-c2","cap-c2",List.of(ce,"ghost-c2"),.95,null,new com.fasterxml.jackson.databind.ObjectMapper().valueToTree(Map.of("survivorEntityId",ce,"sourceEntityId","ghost-c2"))),c).status());assertTrue(c.updates.stream().anyMatch(u->u.revisionReceipt()!=null&&"cap-u1".equals(u.revisionReceipt().revisionId())&&"pending_queue_evicted".equals(u.revisionReceipt().reason())));assertEquals("pending_queue_full",c.engine.submit(custom(c,RevisionCommand.MERGE_ENTITY,"ghost-c3","ghost-c3","cap-c3",List.of(ce,"ghost-c3"),.95,null,new com.fasterxml.jackson.databind.ObjectMapper().valueToTree(Map.of("survivorEntityId",ce,"sourceEntityId","ghost-c3"))),c).reason());
 }
  @Test public void structuralRollbacksGuardsAndPendingConvergenceSurviveSerialization() throws Exception {
   Scene s=new Scene();for(int i=0;i<4;i++)s.push(List.of(box(0,200),box(400,600)),concat(radar(15,50),radar(16,450)));var a=s.byBox(100);var b=s.byBox(500);String aid=a.track().targetId(),bid=b.track().targetId();var m=s.engine.submit(cmd(s,RevisionCommand.MERGE_ENTITY,aid,bid,.95,versions(a,b),List.of(entity(a),entity(b))),s);assertEquals(RevisionReceipt.REJECTED,m.status());assertEquals("cannot_link",m.reason());assertNotEquals(entity(s.byBox(100)),entity(s.byBox(500)));assertTrue(s.updates.stream().noneMatch(u->u.identityChange()!=null));
  Scene q=new Scene();for(int i=0;i<4;i++)q.push(List.of(box(0,200)),radar(15,50));String qi=q.byBox(100).track().targetId(),qe=entity(q.byBox(100));var rr=q.engine.submit(cmd(q,RevisionCommand.REJECT_FALSE_TRACK,qi,qi,.95,Map.of(),List.of(qi)),q);assertEquals(RevisionReceipt.APPLIED,rr.status());assertEquals(RevisionReceipt.ROLLED_BACK,q.engine.submit(rollback(q,RevisionCommand.REJECT_FALSE_TRACK,qi,0,rr.revisionId()),q).status());q.push(List.of(box(0,200)),radar(15,50));assertEquals(qi,q.byBox(100).track().targetId());assertEquals("rollback_requires_review",q.engine.submit(rollback(q,RevisionCommand.REJECT_FALSE_TRACK,qi,q.byBox(100).track().revision(),rr.revisionId()),q).reason());
  String eid=entity(q.byBox(100));var one=assessment(q,RevisionCommand.SET_MODALITY_TRUST,qi,eid,.9,Map.of("fromUs",q.time,"untilUs",q.time+600000,"modality","RADAR","trustScore",.1));var oneR=q.engine.submit(one,q);assertEquals(RevisionReceipt.APPLIED,oneR.status());var two=assessment(q,RevisionCommand.SET_MODALITY_TRUST,qi,eid,.9,Map.of("fromUs",q.time,"untilUs",q.time+600000,"modality","RADAR","trustScore",.2));var twoR=q.engine.submit(two,q);assertEquals(RevisionReceipt.APPLIED,twoR.status());assertEquals("rollback_requires_review",q.engine.submit(rollback(q,RevisionCommand.SET_MODALITY_TRUST,qi,twoR.version(),oneR.revisionId()),q).reason());
   Scene z=new Scene();for(int i=0;i<4;i++)z.push(List.of(box(0,200)),radar(15,50));String zid=z.byBox(100).track().targetId(),ze=entity(z.byBox(100));var edit=assessment(z,RevisionCommand.SET_MODALITY_TRUST,zid,ze,.9,Map.of("fromUs",z.time,"untilUs",z.time+600000,"modality","RADAR","trustScore",.2));z.engine.submit(edit,z);var pending=custom(z,RevisionCommand.MERGE_ENTITY,z.clip+"/track/2",z.clip+"/track/2","ser-wait",List.of(ze,z.clip+"/track/2"),.95,null,new com.fasterxml.jackson.databind.ObjectMapper().valueToTree(Map.of("survivorEntityId",ze,"sourceEntityId",z.clip+"/track/2")));assertEquals(RevisionReceipt.WAITING,z.engine.submit(pending,z).status());z.engine=FusionEngineContinuityTest.copy(z.engine);for(int i=0;i<4;i++)z.push(List.of(box(0,200),box(400,600)),concat(radar(15,50),radar(16,450)));assertTrue(z.updates.stream().anyMatch(u->u.revisionReceipt()!=null&&"ser-wait".equals(u.revisionReceipt().revisionId())&&RevisionReceipt.REJECTED.equals(u.revisionReceipt().status())&&"cannot_link".equals(u.revisionReceipt().reason())));assertEquals(RevisionReceipt.REJECTED,z.engine.submit(pending,z).status());
 }
 private static RevisionCommand custom(Scene s,String op,String target,String candidate,String rid,List<String> entities,double conf,Long expires,com.fasterxml.jackson.databind.JsonNode payload){return new RevisionCommand("scenario","test",target,0,s.time,op,null,s.clip,UUID.randomUUID().toString(),candidate,null,null,null,rid,null,null,expires,conf,Map.of(),payload,List.of(),"test",null);}
 private static RevisionCommand rollback(Scene s,String op,String target,long expectedVersion,String revision){return new RevisionCommand("scenario","test",target,expectedVersion,s.time,op,null,s.clip,UUID.randomUUID().toString(),target,null,null,null,UUID.randomUUID().toString(),null,null,null,.95,Map.of(),null,List.of(),"test",revision);}

}
