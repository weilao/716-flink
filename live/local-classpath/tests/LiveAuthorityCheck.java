package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.*;
import cn.ship716.nav.cluster.LiveOutboxCheck;
import cn.ship716.nav.replay.NavInputEvent;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.*;
import java.util.*;
import static cn.ship716.nav.fusion.LiveIdentityCheck.*;

/** Snapshot before a transaction, restore against a later committed journal. */
public final class LiveAuthorityCheck implements FusionEngine.Outputs {
    private final NavigableMap<Long,JsonNode> records=new TreeMap<>();
    private FusionEngine owner;
    private int frames;
    public void urgent(FastSinkEvent e) {}
    public void tracks(FrameTracks e) { frames++; }
    public void anomaly(AnomalyEvent e) {}
    public void update(SlowSinkEvent e) throws Exception {
        if(e.commit()!=null) {
            check(owner!=null,"replay emitted a second commit");
            var row=owner.authorityPayload(e);
            check(records.put(e.commit().sequence(),LiveOutboxCheck.roundTrip(row))==null,"duplicate publication");
        }
    }
    private static FusionEngine checkpoint(FusionEngine engine) throws Exception {
        var bytes=new ByteArrayOutputStream();
        try (var out=new ObjectOutputStream(bytes)){out.writeObject(engine);}
        try (var in=new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))){
            return (FusionEngine)in.readObject();
        }
    }
    private void frame(FusionEngine engine,long time) throws Exception {
        var image=new ImageFrameEvent("fixture","run","clip",time,time,"frame-"+time+".jpg",(int)(time/40000));
        engine.accept(NavInputEvent.image(image,false),new DetectionResult("fixture","run",time,time,
                List.of(boat(403,300)),0,"ok","live-sampled-onnx"),this);
        engine.onIdle(this);
    }
    private void run() throws Exception {
        var scene=new LiveIdentityCheck();
        owner=scene.engine;
        owner.attachAuthority(records);
        var track=scene.establish();
        var before=checkpoint(owner);
        long time=scene.now+160000;
        frame(owner,time);
        String op=RevisionCommand.REJECT_FALSE_TRACK;
        var command=new RevisionCommand("fixture","run",track.targetId(),0,time,op,null,"clip","cmd",
                track.targetId(),null,null,null,"rev",new RevisionCommand.RevisionScope(op,
                List.of(track.canonicalEntityId()),List.of(track.targetId()),null,null),
                null,null,.99,Map.of(),new com.fasterxml.jackson.databind.ObjectMapper().createObjectNode()
                .put("trackletId",track.targetId()),List.of(),"test",null);
        var receipt=owner.submit(command,this);
        check(records.size()==1,"expected structural commit "+receipt);
        var after=checkpoint(owner);
        owner=null;
        after.attachAuthority(records);
        check(!after.pendingAuthority() && !after.authorityQuarantined(),"checkpoint prefix");
        var restored=checkpoint(before);
        restored.attachAuthority(records);
        check(restored.pendingAuthority() && restored.appliedSequence()==0,"early replay");
        frame(restored,time);
        check(restored.appliedSequence()==1 && !restored.authorityQuarantined(),"commit missing at boundary");
        check("duplicate".equals(restored.submit(command,this).status()),"duplicate receipt");
        var again=checkpoint(restored);
        again.attachAuthority(records);
        check(again.nextClip("second",time+40000).appliedSequence()==1,"sequence reset across clips");
        for (String fault : List.of("binding","version","legacy","corrupt")) {
            ObjectNode row=records.get(1L).deepCopy();
            switch(fault) {
                case "binding" -> ((ObjectNode)row.at("/replay/bindings").get(track.targetId())).put("born",99);
                case "version" -> ((ObjectNode)row.at("/revisionReceipt/afterVersions")).put("bogus",1);
                case "legacy" -> row.remove("replay");
                default -> ((ObjectNode)row.get("replay")).put("command","{");
            }
            var bad=checkpoint(before);
            bad.attachAuthority(new TreeMap<>(Map.of(1L,row)));
            int prior=frames;
            frame(bad,time);
            check(bad.authorityQuarantined() && bad.appliedSequence()==0 && bad.replayReceipt(command)==null,
                    "partial mutation "+fault);
            frame(bad,time+160000);
            check(frames==prior+2 && bad.appliedSequence()==0,"frames stalled "+fault);
        }
        System.out.println("authority: boundary, idempotency, clip sequence, 4 quarantines and continued output passed");
    }
    private void merge() throws Exception {
        var scene=new LiveIdentityCheck();
        owner=scene.engine;
        owner.attachAuthority(records);
        var first=scene.establish();
        // Two non-overlapping fragments, no co-observation constraint.
        scene.frame(12_000_000,false,boat(900,300));
        scene.frame(160_000,false,boat(901,300));
        var second=scene.frame(160_000,false,boat(902,300)).get(0);
        String a=first.canonicalEntityId(),b=second.canonicalEntityId();
        check(a!=null && b!=null && !a.equals(b),"need separate roots");
        var before=checkpoint(owner);
        var op=RevisionCommand.MERGE_ENTITY;
        var command=new RevisionCommand("fixture","run",second.targetId(),0,scene.now,op,null,"clip","merge",
                a,null,null,null,"rev-merge",new RevisionCommand.RevisionScope(op,List.of(a,b),List.of(),null,null),
                null,null,.99,Map.of(),new com.fasterxml.jackson.databind.ObjectMapper().createObjectNode()
                .put("survivorEntityId",a).put("sourceEntityId",b),List.of(),"test",null);
        var receipt=owner.submit(command,this);
        check(records.size()==1,"expected merge "+receipt);
        check(records.get(1L).at("/replay/bindings").size()==2,"only one side bound");
        owner=null;
        before.attachAuthority(records);
        var replay=before.submit(command,this);
        check("duplicate".equals(replay.status()) && replay.afterVersions().equals(receipt.afterVersions())
                && before.appliedSequence()==1 && before.drainRecoveredReceipts().size()==1
                && before.drainRecoveredReceipts().isEmpty(),"merge replay");
        System.out.println("authority: two-root MERGE_ENTITY restored with exact versions");
    }
    private void radar() throws Exception {
        var scene=new LiveIdentityCheck();
        scene.establish();
        long time=scene.now+160000;
        var radar=new RadarSweepEvent("fixture","run","clip",time,time,List.of());
        scene.engine.accept(NavInputEvent.radar(radar),null,scene);
        scene.frame(160000,false,boat(403,300));
        check(scene.last.radarStatus()==FrameTracks.SensorStatus.AVAILABLE && scene.last.radarTimeUs()==time,
                "paired sweep missing");
        scene.frame(160000,false,boat(404,300));
        check(scene.last.radarStatus()==FrameTracks.SensorStatus.MISSING && scene.last.radarTimeUs()==null
                && scene.last.radarClusters().isEmpty() && scene.last.tracks().stream()
                .allMatch(o->o.cluster()==null),"old sweep reused as a measurement");
        System.out.println("radar: paired sweep then missing observation passed");
    }
    public static void main(String[] args) throws Exception {
        new LiveAuthorityCheck().run();
        new LiveAuthorityCheck().merge();
        new LiveAuthorityCheck().radar();
    }
}
