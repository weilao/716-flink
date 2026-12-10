package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.*;
import cn.ship716.nav.replay.NavInputEvent;
import java.util.*;

/** Runs the desktop authority through its public event protocol in the existing reappearance test scene. */
public final class AuthorityScene implements FusionEngine.Outputs {
    public final FusionConfig config = new FusionConfig();
    private final String clip = "authority-scene";
    private final FusionEngine engine;
    private final List<AnomalyEvent> anomalies = new ArrayList<>();
    private final List<SlowSinkEvent> updates = new ArrayList<>();
    private TrackState observed;
    private long time;
    private int frameIndex;

    public AuthorityScene() {
        config.outOfOrderUs = config.pairingWindowUs = 0;
        config.maxCoastFrames = 1;
        config.admissionMinObservations = 2;
        config.admissionMinDurationUs = 200_000;
        engine = new FusionEngine(config,"scenario","test",clip,0);
        EvidenceRingBuffer.nodeCache().clear(engine.evidenceKey());
    }
    private void frame(long elapsed, Integer left, boolean radar) throws Exception {
        time += elapsed;
        int index = ++frameIndex;
        List<RadarPoint> pts = new ArrayList<>();
        if (radar) for (double r : List.of(15.9,16.0,16.1))
            pts.add(new RadarPoint(time,r,0,0,0,0,20,0,0,0,130,50,true));
        var sweep = new RadarSweepEvent("scenario","test",clip,time,time,pts);
        engine.accept(NavInputEvent.radar(sweep),null,this);
        List<DetectionBox> boxes = left==null?List.of():List.of(new DetectionBox(left,0,left+200,100,.99,0,"ship"));
        var image = new ImageFrameEvent("scenario","test",clip,time,time,"fixture.jpg",index);
        engine.accept(NavInputEvent.image(image,false),new DetectionResult("scenario","test",time,time,boxes,0,"ok","fixture"),this);
    }
    public ReviewInput freeze() throws Exception {
        for (int i=0;i<4;i++) frame(200_000,0,true);
        String former = observed.targetId();
        frame(200_000,null,true);
        frame(200_000,null,false);
        frame(200_000,160,false);
        frame(200_000,160,false);
        var target = observed;
        var a = anomalies.stream().filter(e->e.type()==AnomalyEvent.Type.OCCLUSION_RELINK
                && target.targetId().equals(e.targetId()) && former.equals(e.candidateTrackId())).findFirst().orElseThrow();
        var history = new ArrayList<EvidenceRingBuffer.Evidence>();
        var versions = new TreeMap<String,Long>();
        for (String id: List.of(former,target.targetId()))
            history.addAll(EvidenceRingBuffer.nodeCache().read(engine.evidenceKey(),id,time));
        for (var h:history) if(h.track().canonicalEntityId()!=null)
            versions.put(h.track().canonicalEntityId(),h.track().entityVersion());
        var candidates = engine.reviewCandidatesFor(target.targetId());
        var r = new ReviewInput("fixture-review","fixture-attempt",a,time+config.reviewWaitUs,candidates,history,List.of(),versions,target);
        return new ReviewInput(r.reviewId(),r.attemptId(),a,r.expiresAtUs(),candidates,history,List.of(),versions,target,
                engine.reviewEvidence(r,time));
    }
    public void after(long nearest) throws Exception { frame(nearest-time+1,160,false); }
    public RevisionReceipt submit(RevisionCommand cmd) throws Exception { return engine.submit(cmd,this); }
    public int committedChanges() {
        return (int)updates.stream().filter(u->u.identityChange()!=null && u.revisionReceipt()!=null
            && RevisionReceipt.APPLIED.equals(u.revisionReceipt().status())).count();
    }
    public void tracks(FrameTracks f) { observed = f.tracks().isEmpty()?null:f.tracks().get(0).track(); }
    public void urgent(FastSinkEvent e) {}
    public void anomaly(AnomalyEvent e) { anomalies.add(e); }
    public void relinkReview(AnomalyEvent e) { anomalies.add(e); }
    public void update(SlowSinkEvent e) { updates.add(e); }
}
