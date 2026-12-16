package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.*;
import cn.ship716.nav.replay.NavInputEvent;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;

/** Exercise the actual fusion state machine without a broker or an inference engine. */
public final class LiveIdentityCheck implements FusionEngine.Outputs {
    final FusionEngine engine;
    FrameTracks last;
    long now;
    int reviews;

    final Path media;
    LiveIdentityCheck() { this(null); }
    LiveIdentityCheck(Path directory) { this(directory,false); }
    LiveIdentityCheck(Path directory, boolean checks) {
        media = directory;
        var cfg = new FusionConfig();
        if (media != null) cfg.liveIdentityMediaRoot = media.toString();
        cfg.liveIdentityTracking = true;
        cfg.liveVisualChecks = checks;
        cfg.liveIdentityWaitUs = 1_200_000;
        cfg.visionHoldMaxUs = 4_000_000;
        cfg.pairingWindowUs = cfg.outOfOrderUs = 0;
        cfg.trackletCoastUs = 800_000;
        cfg.relinkBaseUs = cfg.relinkHardCapUs = cfg.maxOcclusionGapUs = 10_000_000;
        cfg.validate();
        engine = new FusionEngine(cfg, "fixture", "run", "clip", 0);
    }
    static void check(boolean ok, String label) { if (!ok) throw new AssertionError(label); }
    static DetectionBox boat(int x, int y) { return new DetectionBox(x,y,x+100,y+50,.97,0,"ship"); }
    List<TrackState> frame(long dt, boolean skip, DetectionBox... boxes) throws Exception {
        now += dt;
        String ref = "frame-"+now+".jpg";
        if (media != null && !skip && boxes.length>0)
            ref = photo(media,now,(int)boxes[0].x1(),42);
        var image = new ImageFrameEvent("fixture","run","clip",now,now,ref,(int)(now/40_000));
        engine.accept(NavInputEvent.image(image,false), new DetectionResult("fixture","run",now,now,
                List.of(boxes),0,skip?"skipped":"ok",skip?"live-coast":"live-sampled-onnx"),this);
        engine.onIdle(this);
        check(last.eventTimeUs() == now, "missing frame");
        return last.tracks().stream().map(FrameTracks.Observation::track).toList();
    }
    TrackState establish() throws Exception {
        TrackState t = null;
        for (int i=0;i<3;i++) {
            t = frame(40_000,false,boat(400+i,300)).get(0);
            check(t.operatorNumber() == (i==2?1:0), "number before three detections or late confirmation");
            if (i<2) for (int j=0;j<3;j++)
                check(frame(40_000,true).get(0).missedFrames()==0, "coast counted as miss");
        }
        return t;
    }
    void sampled() throws Exception {
        var id = establish();
        for (int i=0;i<3;i++) {
            var t=frame(40_000,true).get(0);
            var snap=last.tracks().get(0).snapshot();
            check(t.operatorNumber()==1 && t.missedFrames()==0 && snap.measuredBox()==null
                    && snap.predictedBox()!=null, "lost identity on planned coast");
        }
        check(frame(40_000,false).get(0).missedFrames()==1, "first miss");
        check(frame(40_000,true).get(0).missedFrames()==1, "miss incremented on coast");
        check(frame(40_000,false).get(0).missedFrames()==2, "second miss");
        var again=frame(40_000,false,boat(404,300)).get(0);
        check(again.missedFrames()==0 && id.targetId().equals(again.targetId()), "short dropout");
        frame(800_000,true);
        check(last.tracks().get(0).snapshot().predictedBox()!=null, "early expiry");
        check(frame(40_000,true).isEmpty(), "coast without bound");
        for(int i=0;i<3;i++) again=frame(160_000,false,boat(405+i,300)).get(0);
        check(!id.targetId().equals(again.targetId()) && id.canonicalEntityId().equals(again.canonicalEntityId())
                && again.operatorNumber()==1, "dormant identity did not return");
    }
    void ambiguous() throws Exception {
        var old = establish();
        frame(900_000,false);
        for(int i=0;i<6;i++) frame(160_000,false,boat(460,300));
        check(reviews>0 && last.tracks().get(0).track().operatorNumber()==0, "no review or premature number");
        for(int i=0;i<2;i++) frame(160_000,false,boat(460,300));
        check(frame(79_999,true).get(0).operatorNumber()==0, "early timeout");
        var pending=frame(1,true).get(0);
        check(pending.operatorNumber()==0 && !old.canonicalEntityId().equals(pending.canonicalEntityId()),
                "planned coast assigned an identity at the old birth deadline");
        int beforeDeadline=reviews;
        for(int i=0;i<14;i++) frame(160_000,false,boat(460,300));
        check(reviews==beforeDeadline && engine.activeRelinkSubject(pending.targetId(),now)
                && engine.reviewCandidatesFor(pending.targetId()).containsKey(old.targetId())
                && engine.relinkTrackSnapshot(pending.targetId()).operatorNumber()==0,
                "inflight comparison lost its historical candidate or admitted a duplicate number");
    }
    void radar(int x) throws Exception {
        var points=new java.util.ArrayList<RadarPoint>();
        for(int i=0;i<4;i++) points.add(new RadarPoint(now+100_000,25+i*.05,0,0,0,0,50,0,0,25,x+i,325,true));
        engine.accept(NavInputEvent.radar(new RadarSweepEvent("fixture","run","clip",now+100_000,
                now+100_000,points)),null,this);
    }
    void radarHold(boolean returns) throws Exception {
        TrackState old=null;
        for(int i=0;i<6;i++){ radar(450); old=frame(100_000,false,boat(400,300)).get(0); }
        for(int i=1;i<=30;i++) {
            radar(450+i*2);
            var row=frame(100_000,false);
            check(row.size()==1 && row.get(0).targetId().equals(old.targetId()),"radar lost track at "+i);
            check(last.tracks().get(0).snapshot().measuredBox()==null,"projected box marked measured");
        }
        var held=last.tracks().get(0).track();
        check(held.modalityState()==ModalityState.RADAR_SUSTAINED && held.centerX()>490
                && held.lastVisionUs().equals(old.lastVisionUs()), "radar projection "+held);
        if (returns) {
            radar(512);
            var row=frame(100_000,false,boat(462,300));
            check(row.size()==1 && row.get(0).targetId().equals(old.targetId())
                    && row.get(0).operatorNumber()==1 && row.get(0).lastVisionUs()==now,"return lost identity");
        } else {
            for(int i=0;i<11;i++){ radar(510); frame(100_000,false); }
            check(last.tracks().isEmpty(),"radar kept track indefinitely");
        }
    }
    void projectedExitReturn() throws Exception {
        TrackState old=null;
        for (int i=0;i<6;i++) { radar(450); old=frame(100_000,false,boat(400,300)).get(0); }
        for (int i=1;i<=20;i++) { radar(450+i*2); frame(100_000,false); }
        // Exceed radar freshness for coasting, but retain a valid historical
        // range anchor from the last projected sweep.
        for (int i=0;i<5;i++) frame(100_000,false);
        check(last.tracks().isEmpty(),"stale sweep sustained an active track");
        TrackState again=null;
        for (int i=0;i<6;i++) { radar(507); again=frame(100_000,false,boat(457,300)).get(0); }
        check(!old.targetId().equals(again.targetId()) && old.canonicalEntityId().equals(again.canonicalEntityId())
                && again.operatorNumber()==1, "trusted projected exit was not used after retirement");
    }
    void panning() throws Exception {
        TrackState t=null;
        for(int x : new int[]{800,830,854,872,882,872})
            t=frame(160_000,false,boat(x,317)).get(0);
        t=frame(80_000,false,boat(852,306)).get(0);
        String original=t.targetId();
        for(int i=0;i<6;i++) frame(40_000,true);
        var result=frame(40_000,false,boat(738,307));
        check(result.size()==1 && result.get(0).targetId().equals(original)
                && result.get(0).operatorNumber()==1,"pan with variable cadence broke continuity");
    }
    void edgeReentry(boolean left) throws Exception {
        TrackState known = null;
        for (int width : new int[]{80,74,66,60,108}) {
            var box = new DetectionBox(left ? 0 : 1920-width,300,left ? width : 1920,360,.91,0,"ship");
            known=frame(80_000,false,box).get(0);
        }
        check(known.operatorNumber()==1,"edge target not established");
        for (int i=0;i<6;i++)frame(40_000,true);
        int x=left ? 180 : 1632;
        var rows=frame(40_000,false,new DetectionBox(x,316,x+108,356,.94,0,"ship"));
        check(rows.size()==1 && rows.get(0).targetId().equals(known.targetId())
                && rows.get(0).operatorNumber()==1,"clipped return changed identity");
    }
    void twoShips() throws Exception {
        // Opposing courses. Reverse observation order, omit a ship and then
        // both at the crossing. Verify identity after their x order changes.
        Long a=null,b=null;
        for(int i=0;i<=32;i++) {
            int x=300+12*i, y=684-12*i;
            DetectionBox left=boat(x,300), right=boat(y,343);
            DetectionBox[] boxes=i==16?new DetectionBox[0]:i==15?new DetectionBox[]{right}
                    :i%2==0?new DetectionBox[]{left,right}:new DetectionBox[]{right,left};
            var ts=frame(80_000,false,boxes);
            if(i<3||i==15||i==16) continue;
            var active=ts.stream().filter(t->Objects.equals(t.lastVisionUs(),now))
                    .sorted(Comparator.comparingDouble(TrackState::centerY)).toList();
            check(active.size()==2,"crossing missed at "+i);
            if(a==null){a=active.get(0).operatorNumber(); b=active.get(1).operatorNumber();}
            check(a>0 && b>0 && !a.equals(b) && a.equals(active.get(0).operatorNumber())
                    && b.equals(active.get(1).operatorNumber()), "switched or merged at "+i);
        }
        frame(900_000,false);
        for(int i=0;i<6;i++) frame(160_000,false,boat(685,300),boat(300,343));
        var t=last.tracks();
        check(t.size()==2 && !Objects.equals(t.get(0).track().canonicalEntityId(),
                t.get(1).track().canonicalEntityId()), "unverified join after double loss");
    }
    static void appearance() {
        var a=new java.awt.image.BufferedImage(80,40,java.awt.image.BufferedImage.TYPE_INT_RGB);
        check(LiveHullAppearance.describe(a)==null,"featureless crop");
        var b=new java.awt.image.BufferedImage(80,40,java.awt.image.BufferedImage.TYPE_INT_RGB);
        for(int y=0;y<40;y++) for(int x=0;x<80;x++) {
            a.setRGB(x,y,x<40?0xabcabc:0x222222);
            b.setRGB(x,y,x>=40?0xabcabc:0x222222);
        }
        var s=LiveHullAppearance.describe(a);
        var t=LiveHullAppearance.describe(b);
        check(LiveHullAppearance.consistent(List.of(s,s),List.of(s,s)),"repeat views");
        check(!LiveHullAppearance.consistent(List.of(s),List.of(s,s)),"one archived picture");
        check(!LiveHullAppearance.consistent(List.of(s,s),List.of(t,s)),"one contradictory view");
        check(!LiveHullAppearance.multipleViews(List.of(s,t,t),List.of(s,s,s)),
                "a single matching old view counted three times");
        check(!LiveHullAppearance.multipleViews(List.of(s,s,s),List.of(s,t,t)),
                "a single matching current view counted three times");
        check(LiveHullAppearance.multipleViews(List.of(s,t,s),List.of(s,s,t)),
                "three disjoint matching pairs");
    }
    static String photo(Path media,long key,int x,long seed) throws Exception {
        var image=new java.awt.image.BufferedImage(1120,600,java.awt.image.BufferedImage.TYPE_INT_RGB);
        var noise=new Random(seed);
        var g=image.createGraphics();
        for(int i=-600;i<1024;i+=16) for(int j=0;j<600;j+=16) {
            g.setColor(new java.awt.Color(noise.nextInt(0xffffff)));
            g.fillRect(i+x,j,16,16);
        }
        g.setColor(java.awt.Color.WHITE); g.fillRect(x,300,100,50);
        g.setColor(java.awt.Color.BLACK); g.fillRect(x+20,302,44,48);
        g.dispose();
        var path=media.resolve("%064x.jpg".formatted(key));
        javax.imageio.ImageIO.write(image,"jpg",path.toFile());
        return path.toString();
    }
    static void mediaCheck() throws Exception {
        var dir=Files.createTempDirectory("test-hull-");
        try {
            String a=photo(dir,1,400,42), b=photo(dir,2,560,42), c=photo(dir,3,560,89);
            check(LiveHullAppearance.pan(dir.toString(),a,boat(400,300),b,boat(560,300)), "pan not recovered");
            check(!LiveHullAppearance.pan(dir.toString(),a,boat(400,300),c,boat(560,300)), "different background");
            new LiveIdentityCheck(dir).sampled();
            var test = new LiveIdentityCheck(dir, true);
            for (int i=0;i<8;i++) test.frame(160_000,false,boat(400+i,300));
            check(test.last.tracks().get(0).track().operatorNumber()==1,"missing initial public identity");
            test.frame(1_050_000,false);
            test.frame(160_000,false,boat(410,300));
            test.frame(160_000,false,boat(412,300));
            check(test.reviews > 0 && test.last.tracks().get(0).track().operatorNumber()==0,
                    "second measured sighting must launch a review before assigning a number");
            for(int i=0;i<4;i++) check(test.frame(40_000,true).get(0).operatorNumber()==0,
                    "coast provided false relink evidence");
            for(int i=0;i<4;i++) test.frame(160_000,false,boat(414+i,300));
            var restored=test.last.tracks().get(0).track();
            check(restored.operatorNumber()==1 && test.engine.hypothesisCommitted(restored.targetId()),
                    "an early review suppressed an independent multi-view return");
        } finally {
            try(var files=Files.list(dir)){for(var file:files.toList()) Files.delete(file);}
            Files.delete(dir);
        }
    }
    public static void main(String[] args) throws Exception {
        var distant = new DetectionBox(100,400,200,440,.97,0,"ship");
        var closer = new DetectionBox(300,400,425,450,.99,0,"ship");
        check(LiveHullAppearance.rangeScale(distant,25,closer,20) == 1, "projection scale mismatch");
        check(LiveHullAppearance.rangeScale(distant,25,closer,40) < .85
                && LiveHullAppearance.rangeScale(distant,Double.NaN,closer,20) == 0,
                "unexpected physical extent agreement");
        var cfg = new FusionConfig();
        var wall = new DetectionBox(1345,423,1920,1080,.74,0,"ship");
        check(FusionEngine.waterSurfaceBox(wall,1920,1080,cfg),"changed offline filter");
        cfg.liveIdentityTracking = cfg.liveRejectLargeCornerBoxes = true;
        cfg.minWaterlineBottomRatio = .36;
        check(!FusionEngine.waterSurfaceBox(wall,1920,1080,cfg) &&
                !FusionEngine.waterSurfaceBox(boat(10,310),1920,1080,cfg),"shore boxes admitted");
        check(FusionEngine.waterSurfaceBox(boat(10,382),1920,1080,cfg) &&
                FusionEngine.waterSurfaceBox(new DetectionBox(1345,423,1920,1080,.75,0,"ship"),1920,1080,cfg)
                && FusionEngine.waterSurfaceBox(boat(1820,1030),1920,1080,cfg),"retained hull discarded");
        appearance();
        mediaCheck();
        new LiveIdentityCheck().ambiguous();
        new LiveIdentityCheck().radarHold(true);
        new LiveIdentityCheck().radarHold(false);
        new LiveIdentityCheck().projectedExitReturn();
        new LiveIdentityCheck().panning();
        new LiveIdentityCheck().edgeReentry(true);
        new LiveIdentityCheck().edgeReentry(false);
        new LiveIdentityCheck().twoShips();
        System.out.println("identity: sampled / missed / lost / dormant return / bounded wait / crossing passed");
    }
    public void urgent(FastSinkEvent e){}
    public void anomaly(AnomalyEvent e){}
    public void tracks(FrameTracks frame){ last=frame; }
    public void update(SlowSinkEvent e){}
    public void relinkReview(AnomalyEvent e){ reviews++; }
}
