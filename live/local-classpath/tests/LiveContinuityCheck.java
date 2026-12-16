package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.*;
import cn.ship716.nav.replay.NavInputEvent;
import java.io.*;
import java.util.List;
import static cn.ship716.nav.fusion.LiveIdentityCheck.*;

/** Use the same Java serialization as active-clips-v1 and real assignment, without a broker. */
public final class LiveContinuityCheck {
    private final LiveIdentityCheck output = new LiveIdentityCheck();
    private FusionEngine engine = output.engine;
    private int index;
    private long now;

    private void restart() throws Exception {
        var bytes = new ByteArrayOutputStream();
        try (var out = new ObjectOutputStream(bytes)) { out.writeObject(engine); }
        try (var in = new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            engine = (FusionEngine) in.readObject();
        }
        engine.beginDetectorRecovery();
    }

    private List<TrackState> next(int frames, long dt, String status, CameraMotionEstimate motion,
                                  DetectionBox... boxes) throws Exception {
        index += frames;
        now += dt;
        String backend = status.equals("skipped") ? "live-coast" : "live-bridge-onnx";
        var frame = new ImageFrameEvent("fixture","run","clip",now,now,"test-"+index+".jpg",index);
        engine.accept(NavInputEvent.image(frame, false), new DetectionResult("fixture","run",now,now,
                List.of(boxes),0,status,backend,null,motion), output);
        engine.onIdle(output);
        check(output.last.eventTimeUs()==now, "frame missing");
        return output.last.tracks().stream().map(FrameTracks.Observation::track).toList();
    }

    private CameraMotionEstimate motion(int previous, double fraction, double error) {
        return new CameraMotionEstimate(4,1,.95,fraction,error,1920,1080,previous);
    }

    private double offset() throws Exception {
        var field = FusionEngine.class.getDeclaredField("cumulativeEgoOffsetX");
        field.setAccessible(true);
        return field.getDouble(engine);
    }

    private void measuredClock() throws Exception {
        next(1,40_000,"ok",null);
        next(6,240_000,"ok",motion(1,.9,1));
        restart();
        next(1,40_000,"skipped",null);
        next(1,40_000,"missing",null);
        next(5,200_000,"ok",motion(7,.9,2));
        check(offset()==8,"6/7-frame motion, failed inference or restore");
        next(13,500_000,"ok",motion(index,.9,2));
        check(offset()==12,"500ms inclusive");
        next(1,500_001,"ok",motion(index,.9,2));
        next(1,40_000,"ok",motion(index-1,.9,2));
        next(1,40_000,"ok",motion(index,.2,1));
        next(1,40_000,"ok",motion(index,.9,15));
        check(offset()==12,"expired, mismatched or weak motion accepted");
    }

    private void alternatingCameras() throws Exception {
        engine.enableParallelMotion();
        next(1,40_000,"ok",null);
        next(2,80_000,"ok",null);
        next(2,80_000,"ok",motion(1,.9,1));
        check(offset()==2,"overlapping motion interval applied twice");
        restart();
        next(2,80_000,"ok",motion(3,.9,1));
        check(offset()==4,"second detector lost its reference on restore");
        next(1,40_000,"skipped",null);
        next(1,40_000,"ok",motion(8,.9,1));
        next(2,80_000,"ok",motion(5,.2,1));
        next(2,350_000,"ok",motion(7,.9,1));
        next(2,80_000,"ok",motion(7,.9,1));
        check(offset()==4,"coast, weak or expired pair accepted");
    }

    private String establishAndRestore() throws Exception {
        var t = output.establish();
        now = output.now;
        index = (int)(now/40_000);
        restart();
        return t.targetId();
    }

    private void evidence() throws Exception {
        String id = establishAndRestore();
        for(int i=0;i<3;i++) {
            next(1,40_000,"skipped",null);
            var state = next(5,200_000,"ok",motion(index-1,.9,2),
                    boat(406+4*i,300),boat(1250-i,520));
            check(state.stream().anyMatch(t -> id.equals(t.targetId()) && t.operatorNumber()==1
                    && t.missedFrames()==0), "lost confirmed vessel");
            check(engine.protecting(id,now)==(i<2),"must have three unambiguous observations");
            if(i==2) check(state.stream().anyMatch(t -> t.operatorNumber()==2), "independent vessel suppressed");
        }
    }

    private void expiry() throws Exception {
        String id = establishAndRestore();
        next(6,240_000,"ok",null);
        long start = now;
        check(engine.protecting(id,start),"missing protection");
        next(21,840_000,"skipped",null);
        check(output.last.tracks().isEmpty(),"protection extended a stale prediction");
        next(1,40_000,"ok",null,boat(460,300));
        for(int i=0;i<13;i++) next(4,160_000,"ok",null,boat(460,300));
        check(now-start==2_960_000,"test must exercise the gap past normal two-second admission");
        long assigned = output.last.tracks().get(0).track().operatorNumber();
        check(assigned==0 && output.reviews>0, "birth deadline overrode a pending identity review");
        next(4,160_000,"ok",null,boat(460,300));
        check(now-start>=3_000_000 && !engine.protecting(id,now),"protection did not expire");
        check(output.last.tracks().get(0).track().operatorNumber()==assigned,"protection expiry changed identity");
    }

    public static void main(String[] args) throws Exception {
        new LiveContinuityCheck().measuredClock();
        new LiveContinuityCheck().alternatingCameras();
        new LiveContinuityCheck().evidence();
        new LiveContinuityCheck().expiry();
        System.out.println("continuity: restored clock, three sightings, independent vessel, bounded wait passed");
    }
}
