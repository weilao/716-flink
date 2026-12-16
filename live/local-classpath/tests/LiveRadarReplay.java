package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.*;
import cn.ship716.nav.replay.NavInputEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;

/** Replay recorded camera measurements and de-duplicated sweeps, without any historical track IDs. */
public final class LiveRadarReplay implements FusionEngine.Outputs {
    private static final ObjectMapper JSON = new ObjectMapper();
    private final Map<Integer,FrameTracks> frames = new TreeMap<>();
    private record Input(long at, NavInputEvent event, DetectionResult result) {}

    public static void main(String[] args) throws Exception {
        new LiveRadarReplay().replay(Path.of(args[0]));
    }

    private void replay(Path input) throws Exception {
        var cfg = new FusionConfig();
        cfg.liveIdentityTracking = true;
        cfg.trackletCoastUs = 800_000;
        cfg.historyHorizonUs = cfg.relinkBaseUs = cfg.relinkHardCapUs = cfg.maxOcclusionGapUs = 30_000_000;
        cfg.validate();
        var events = new ArrayList<Input>();
        var sweeps = new HashSet<Long>();
        for (String line : Files.readAllLines(input)) {
            var row = JSON.readTree(line);
            int i = row.required("frame").asInt();
            long at = row.required("time").asLong();
            var boxes = JSON.treeToValue(row.required("boxes"), DetectionBox[].class);
            var frame = new ImageFrameEvent("fixture","radar","clip",at,at,"frame-"+i+".jpg",i);
            events.add(new Input(at,NavInputEvent.image(frame,false),new DetectionResult("fixture","radar",at,at,
                    List.of(boxes),0,row.required("status").asText(),row.required("backend").asText())));
            if (row.hasNonNull("sweep")) {
                var sweep = JSON.treeToValue(row.get("sweep"),RadarSweepEvent.class);
                long ts = sweep.eventTimeUs();
                if (sweeps.add(ts)) events.add(new Input(ts,NavInputEvent.radar(
                        new RadarSweepEvent("fixture","radar","clip",ts,ts,sweep.points())),null));
            }
        }
        events.sort(Comparator.comparingLong(Input::at));
        var engine = new FusionEngine(cfg,"fixture","radar","clip",events.get(0).at()-1);
        for (var e : events) engine.accept(e.event(),e.result(),this);
        engine.onIdle(this);
        if (frames.size()+sweeps.size()!=events.size()) throw new AssertionError("frame count");
        for (var row : frames.values()) for (var obs : row.tracks()) {
            if (obs.snapshot().measuredBox()==null) continue;
            var t=obs.track();
            System.out.println(row.frameIndex()+" "+t.targetId()+" #"+t.operatorNumber()+" "+obs.radarStatus()
                    +" range="+t.rangeM());
        }
    }
    public void tracks(FrameTracks frame) {
        if (frames.put(frame.frameIndex(),frame)!=null) throw new AssertionError("duplicate frame");
    }
    public void relinkReview(AnomalyEvent event) {}
    public void urgent(FastSinkEvent event) {}
    public void anomaly(AnomalyEvent event) {}
    public void update(SlowSinkEvent event) {}
}
