package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.*;
import cn.ship716.nav.replay.NavInputEvent;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Run against the assembled live JAR. Only the observations are synthetic. */
public final class LiveRelinkCheck implements FusionEngine.Outputs {
    private static final long STEP = 240_000;
    private final String clip;
    private final FusionEngine engine;
    private final List<AnomalyEvent> reviews = new ArrayList<>();
    private long time;
    private FrameTracks latest;
    private boolean bridging;

    private LiveRelinkCheck(String clip, boolean extended) {
        this.clip = clip;
        var cfg = new FusionConfig();
        cfg.outOfOrderUs = cfg.pairingWindowUs = 0;
        if (extended) {
            cfg.relinkBaseUs = 15_000_000;
            cfg.relinkHardCapUs = cfg.maxOcclusionGapUs = cfg.historyHorizonUs = 20_000_000;
        }
        cfg.validate();
        check(cfg.relinkMemoryUs(0, 0, 0, 0) == (extended ? 15_000_000 : 3_500_000), "base");
        check(cfg.relinkMemoryUs(1, 1, 1, 1) == (extended ? 20_000_000 : 9_500_000), "cap");
        engine = new FusionEngine(cfg, "fixture", "live", clip, 0);
    }

    private static void check(boolean valid, String label) {
        if (!valid) throw new AssertionError(label);
    }

    private TrackState frame(long elapsed, int x) throws Exception {
        time += elapsed;
        var image = new ImageFrameEvent("fixture", "live", clip, time, time, "frame-" + time + ".jpg",
                Math.toIntExact(time / 40_000));
        List<DetectionBox> boxes = x < 0 ? List.of() : List.of(new DetectionBox(x, 420, x+120, 500, .99, 0, "ship"));
        engine.accept(NavInputEvent.image(image, false),
                new DetectionResult("fixture", "live", time, time, boxes, 0, "ok",
                        bridging ? "live-bridge-onnx" : "live-sampled-onnx"), this);
        engine.onIdle(this);
        check(latest != null && latest.eventTimeUs() == time, clip + " missing frame " + time);
        if (x < 0) return null;
        check(latest.tracks().size() == 1, clip + " expected one track at " + time);
        return latest.tracks().get(0).track();
    }

    private TrackState establish() throws Exception {
        TrackState first = null;
        for (int i = 0; i < 6; i++) first = frame(STEP, 600+i);
        check(first.canonicalEntityId() != null && first.operatorNumber() > 0, clip + " unconfirmed");
        return first;
    }

    private void bridge() throws Exception {
        var first = establish();
        bridging = true;
        for (int i = 1; i <= 50; i++) {
            var next = frame(STEP, 605+i);
            check(first.targetId().equals(next.targetId())
                    && first.canonicalEntityId().equals(next.canonicalEntityId())
                    && first.operatorNumber().equals(next.operatorNumber()), "bridge broke at " + i);
        }
        check(reviews.isEmpty(), "continuous track generated relink review");
        System.out.println("bridge: 50 anchors at 240 ms retained ship #" + first.operatorNumber());
    }

    private void returningDuringCatchup() throws Exception {
        var first = establish();
        frame(800_000, -1);
        bridging = true;
        var next = frame(5_200_000, 655);
        for (int i = 0; i < 17; i++) next = frame(STEP, 655);
        check(reviews.size() == 1 && first.targetId().equals(reviews.get(0).candidateTrackId()),
                "missing or repeated identity review during catchup");
        check(next.operatorNumber() == 0 && !first.canonicalEntityId().equals(next.canonicalEntityId()),
                "assigned a new number or merged before verification");
        System.out.println("return during catchup: one review, number still pending after 4 s");
    }

    private void staleRevision() throws Exception {
        var track = establish();
        var versions = Map.of("entity:before-failure", 1L);
        var scope = new RevisionCommand.RevisionScope("entity", List.of("before-failure"),
                List.of(track.targetId()), 1L, time);
        var invariant = new TargetInvariant(List.of(new TargetInvariant.Binding(track.targetId(),
                "stale-tracklet", 1L, "before-failure", EntityIdentity.TrackPhase.CONFIRMED)),
                1L, time, TargetInvariant.digest(List.of()), versions, versions);
        var cmd = new RevisionCommand("fixture", "live", track.targetId(), 1L, time, "MERGE_ENTITY",
                null, clip, "old-reply", null, null, null, null, "old-reply", scope, time, null, null,
                Map.of("before-failure", 1L), null, List.of(), "test", null, invariant);
        var receipt = engine.submit(cmd, this);
        check(RevisionReceipt.REJECTED.equals(receipt.status()) && receipt.decisionAudit() != null
                && !receipt.decisionAudit().observedVersions().containsKey("entity:before-failure")
                && RevisionReceipt.REJECTED.equals(engine.submit(cmd, this).status()), "stale revision not rejected");
        check(track.canonicalEntityId().equals(frame(STEP, 606).canonicalEntityId()), "stale revision mutated identity");
        System.out.println("stale reply rejected twice, tracking continued");
    }

    private void gap(long duration, boolean expectReview) throws Exception {
        var first = establish();
        frame(800_000, -1); // Explicit loss of support. The gap starts at the last actual detection.
        var next = frame(duration - 800_000, 675);
        for (int i = 0; i < 5; i++) next = frame(STEP, 675);
        check(!first.targetId().equals(next.targetId()) && next.canonicalEntityId() != null,
                clip + " expected a new confirmed track");
        check(!first.canonicalEntityId().equals(next.canonicalEntityId()), clip + " unverified merge");
        String target = next.targetId();
        boolean nominated = reviews.stream().anyMatch(a -> a.type() == AnomalyEvent.Type.OCCLUSION_RELINK
                && target.equals(a.targetId()) && first.targetId().equals(a.candidateTrackId()));
        check(expectReview ? nominated : reviews.isEmpty(), clip + " unexpected reviews: " + reviews);
        System.out.println(clip + ": gap=" + duration + " us, predecessor nominated=" + nominated);
    }

    public static void main(String[] args) throws Exception {
        new LiveRelinkCheck("bridge", true).bridge();
        new LiveRelinkCheck("return", true).returningDuringCatchup();
        new LiveRelinkCheck("stale", true).staleRevision();
        new LiveRelinkCheck("default", false).gap(12_000_000, false);
        new LiveRelinkCheck("extended", true).gap(12_000_000, true);
        new LiveRelinkCheck("expired", true).gap(21_000_000, false);
    }

    public void tracks(FrameTracks frame) { latest = frame; }
    public void relinkReview(AnomalyEvent event) { reviews.add(event); }
    public void urgent(FastSinkEvent event) {}
    public void anomaly(AnomalyEvent event) {}
    public void update(SlowSinkEvent event) {}
}
