package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.*;
import cn.ship716.nav.fusion.FastLaneFusionFunction.Pending;
import cn.ship716.nav.fusion.FastLaneFusionFunction.Recheck;
import cn.ship716.nav.replay.NavInputEvent;
import java.io.*;
import java.util.*;

/** Real fusion observations and serialized review state, without a running cluster. */
public final class LiveReviewRecoveryCheck implements FusionEngine.Outputs {
    private final FusionConfig config = new FusionConfig();
    private final FusionEngine engine;
    private final FastLaneFusionFunction lane;
    private final String run;
    private final Map<String,Pending> queue = new LinkedHashMap<>();
    private AnomalyEvent trigger;
    private long now;

    private LiveReviewRecoveryCheck() throws Exception {
        this(false, false);
    }

    private LiveReviewRecoveryCheck(boolean two) throws Exception {
        this(two, false);
    }

    private LiveReviewRecoveryCheck(boolean two, boolean immediate) throws Exception {
        config.liveIdentityTracking = true;
        if (immediate) {
            config.liveVisualChecks = true;
            config.liveIdentityWaitUs = 2_000_000;
            config.relinkReviewLeaseUs = 8_000_000;
        }
        config.pairingWindowUs = config.outOfOrderUs = 0;
        config.trackletCoastUs = 800_000;
        config.relinkBaseUs = config.relinkHardCapUs = config.maxOcclusionGapUs = 30_000_000;
        config.validate();
        run = two ? "competing" : "renew";
        engine = new FusionEngine(config, "fixture", run, "clip", 0);
        lane = new FastLaneFusionFunction(config, null, false);
        for (int i=0; i<6; i++) frame(160_000, 400, two ? 530 : -1);
        if (two) frame(160_000,400);
        frame(900_000, -1);
        for (int i=0; i<(immediate ? 2 : 6) && trigger==null; i++) frame(immediate ? 84_000 : 160_000, 460);
        check(trigger != null, "ambiguous return did not trigger review");
    }

    private void frame(long dt, int x) throws Exception {
        frame(dt,x,-1);
    }
    private void frame(long dt, int x,int other) throws Exception {
        now += dt;
        var image = new ImageFrameEvent("fixture",run,"clip",now,now,"image-"+now+".jpg",(int)(now/40_000));
        var boxes = new ArrayList<DetectionBox>();
        for (int left : new int[]{x,other}) if (left>=0)
            boxes.add(new DetectionBox(left,300,left+100,350,.98,0,"ship"));
        engine.accept(NavInputEvent.image(image,false), new DetectionResult("fixture",run,now,now,
                boxes,0,"ok","live-sampled-onnx"),this);
        engine.onIdle(this);
    }

    private static void check(boolean ok, String label) { if (!ok) throw new AssertionError(label); }
    private static Pending restore(Pending item) throws Exception {
        var bytes = new ByteArrayOutputStream();
        try (var output = new ObjectOutputStream(bytes)) { output.writeObject(item); }
        try (var input = new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            return ((Pending)input.readObject()).restored();
        }
    }

    private List<Pending> tick() {
        return FastLaneFusionFunction.reconcileReviews(queue, engine, now, 1_000_000, false);
    }

    // Do not restore the lane. The GPU can disappear while camera frames keep arriving.
    private void gpuOnly(boolean earlyTimeout) throws Exception {
        // Explicit long-wait variant exercises renewal beyond a model timeout.
        // The legacy 1.2 s boundary is exercised in LiveIdentityCheck.
        config.liveIdentityWaitUs = 2 * config.reviewWaitUs + 1_000_000;
        long generation = engine.relinkEvidenceGeneration(trigger.targetId());
        long deadline = FastLaneFusionFunction.firstRelinkDeadline(engine, trigger, config.reviewWaitUs);
        check(deadline == Math.min(now + config.reviewWaitUs, engine.relinkEvidenceDeadline(trigger.targetId())),
                "review must respect both the configured wait and hypothesis lifetime");
        var first = new Pending(trigger, "first", deadline, now, null, generation);
        var original = new Pending(trigger, "first", deadline, now, lane.request(first,engine,true), generation);
        queue.put(first.id(), original);
        for (int i=0; i<(earlyTimeout ? 2 : 24); i++) {
            frame(160_000,460);
            check(tick().isEmpty() && queue.get(first.id()) == original, "premature cancellation");
        }
        var json = new com.fasterxml.jackson.databind.ObjectMapper();
        var timeout = json.createObjectNode().put("attempt_id", first.attempt()).put("reason","slow_timeout");
        check(!FastLaneFusionFunction.markFailedReview(queue, first.attempt(),
                json.createObjectNode().put("reason","different_vessel"), now), "retry of normal verdict");
        if (earlyTimeout) {
            timeout.put("reason","score_below_threshold").putObject("evidence").putObject("visual")
                    .putObject("model_comparison").put("verdict","uninformative").put("reason","timeout");
            check(FastLaneFusionFunction.markFailedReview(queue,first.attempt(),timeout,now), "ignored timeout");
        } else {
            while (now + 160_000 < deadline) {
                frame(160_000,460);
                check(tick().isEmpty(), "valid review dropped while waiting for model");
            }
            frame(160_000,460);
        }
        var retired = tick();
        check(retired.size()==1 && retired.get(0).attempt().equals(original.attempt())
                && queue.size()==1, "no Qwen-only timeout recovery");
        var retry = queue.values().iterator().next();
        check(retry.recheck() == Recheck.RETRY && retry.expiresAtUs() == Math.min(now + 1_000_000L,
                engine.relinkEvidenceDeadline(trigger.targetId()))
                && retry.anomaly().eventTimeUs()==now && !retry.attempt().equals(first.attempt()), "bad retry deadline");
        var input = lane.request(retry,engine,true);
        check(input.evidenceBundle().observedAtUs() == now && input.evidenceBundle().crops().stream()
                .anyMatch(c -> c.eventTimeUs()==now && c.targetId().equals(trigger.targetId())), "stale images");
        queue.put(retry.id(),new Pending(retry.anomaly(),retry.id(),retry.expiresAtUs(),now,input,generation,Recheck.RETRY));
        check(!FastLaneFusionFunction.markFailedReview(queue, first.attempt(),timeout,now)
                && tick().isEmpty() && queue.containsKey(retry.id()), "late original released retry");
        timeout.put("attempt_id", retry.attempt());
        check(FastLaneFusionFunction.markFailedReview(queue,retry.attempt(),timeout,now)
                && tick().size()==1 && queue.isEmpty(),"Qwen retry loop");
    }

    private void verify() throws Exception {
        long generation = engine.relinkEvidenceGeneration(trigger.targetId());
        var original = new Pending(trigger,"original",now+100_000,now,null,generation);
        var frozen = lane.request(original,engine,true);
        var restored = restore(new Pending(trigger,"original",original.expiresAtUs(),now,frozen,generation));
        queue.put(restored.id(), restored);
        check(tick().isEmpty(), "replaced a valid attempt");
        frame(160_000,460);
        check(tick().size()==1 && queue.size()==1, "stale attempt was not replaced");
        var retry = queue.values().iterator().next();
        check(retry.recheck()==Recheck.RETRY && !retry.attempt().equals(original.attempt())
                && retry.frozen()==null && retry.anomaly().eventTimeUs()==now,"reused old evidence or attempt");
        var newer = lane.request(retry,engine,true);
        check(newer.evidenceBundle().observedAtUs() > frozen.evidenceBundle().observedAtUs()
                && newer.evidenceBundle().crops().stream().anyMatch(c -> c.eventTimeUs()==now)
                && newer.candidateVersions().equals(engine.reviewCandidatesFor(trigger.targetId())),
                "missing current evidence or candidates");
        queue.put(retry.id(),restore(retry));
        check(tick().isEmpty() && queue.size()==1, "retried twice");
        queue.put(retry.id(),restore(new Pending(retry.anomaly(),retry.id(),now,now,newer,generation,Recheck.RETRY)));
        check(tick().size()==1 && queue.isEmpty(), "retry loop after second restore");
        queue.put("old",new Pending(trigger,"old",now+1_000_000,now,null,generation+1).restored());
        queue.put("natural",new Pending(retry.anomaly(),"natural",now+1_000_000,0,null,generation));
        check(tick().size()==1 && queue.keySet().equals(Set.of("natural")), "duplicated fresh candidate");
        queue.clear();
        queue.put("wait",new Pending(retry.anomaly(),"wait",now,now,newer,generation).restored());
        check(tick().size()==1 && queue.get("wait").recheck()==Recheck.WAIT_FOR_IMAGE,
                "replayed without a fresh measurement");
        check(tick().isEmpty() && queue.containsKey("wait"), "reused the same image");
        frame(160_000,460);
        check(tick().isEmpty() && queue.values().iterator().next().recheck()==Recheck.RETRY,
                "never resumed after fresh detection");
        frame(1_000_000,-1);
        check(tick().size()==1 && queue.isEmpty(), "retired target still scheduled");
        System.out.println("LiveReviewRecoveryCheck passed");
    }

    private ReviewInput sample(AnomalyEvent a, String id) throws Exception {
        var item = new Pending(a,id,FastLaneFusionFunction.firstRelinkDeadline(engine,a,config.reviewWaitUs),
                now,null,engine.relinkEvidenceGeneration(a.targetId()));
        var snapshot = lane.request(item,engine,false);
        queue.put(id,new Pending(a,id,item.expiresAtUs(),now,snapshot,item.evidenceGeneration()));
        return new ReviewInput(id,item.attempt(),a,item.expiresAtUs(),snapshot.candidateVersions(),
                snapshot.history(),snapshot.rawRadar(),snapshot.expectedEntityVersions(),
                engine.relinkTrackSnapshot(a.targetId()),snapshot.evidenceBundle(),
                engine.previousLocalMiss(snapshot.evidenceBundle()));
    }

    private void onlineVisualPolicy() throws Exception {
        config.liveVisualChecks = true;
        try (var endpoint = new cn.ship716.nav.agent.LiveVisualCheck.Endpoint()) {
            var first = sample(trigger, "online-first");
            endpoint.verdict = "uninformative";
            var answer = endpoint.evaluate(first,config);
            check(endpoint.modelCalls == 1 && answer.command()==null,
                    "unresolved return should receive one advisory comparison: " + answer.review());
            var info = endpoint.lastPair.required("live_review");
            check(first.reviewId().equals(info.required("review_id").asText())
                    && trigger.clipId().equals(info.required("clip_id").asText())
                    && info.required("trigger_frame").asInt()>0
                    && trigger.targetId().equals(info.required("target_id").asText()),
                    "work lost its trigger identity: "+info);
        }
    }

    private void escalate() throws Exception {
        try (var endpoint = new cn.ship716.nav.agent.LiveVisualCheck.Endpoint()) {
            var first = sample(trigger, "first");
            var result = endpoint.evaluate(first, config);
            check(result.command()==null && endpoint.modelCalls==0 && !result.review().path("vlm_invoked").asBoolean()
                    && result.review().at("/evidence/visual/local_identity_miss").asBoolean(),
                    "first sample must remain local: "+result.review());
            FastLaneFusionFunction.recordLocalOutcome(queue,engine,"wrong",result.review(),now);
            FastLaneFusionFunction.recordLocalOutcome(queue,engine,first.attemptId(),result.review(),now);
            check(engine.previousLocalMiss(first.evidenceBundle())==null,"one sample counted twice");
            queue.clear();
            frame(160_000,460);
            var second=sample(engine.recoveryRelinkSample(trigger.targetId(),
                    first.evidenceBundle().observedAtUs(),now),"second");
            check(second.previousLocalMissUs()!=null,"missing first failure");
            for (String verdict:List.of("uninformative","contradict","support")) {
                endpoint.verdict=verdict;
                int before=endpoint.modelCalls;
                var answer=endpoint.evaluate(second,config);
                check(endpoint.modelCalls==before+1,"expected one visual request: "+answer.review());
                String fresh=endpoint.lastPair.at("/query/track_id").asText();
                String history=endpoint.lastPair.at("/candidate/track_id").asText();
                check(fresh.startsWith(trigger.targetId()+"/frame/") && fresh.endsWith("/"+now)
                        && history.startsWith(trigger.candidateTrackId()+"/frame/"),"wrong candidate or old query");
                if (!"support".equals(verdict)) {
                    check(answer.command()==null,"ambiguous/negative answer merged");
                    continue;
                }
                check(answer.command()!=null,"strong same-vessel answer not admitted: "+answer.review());
                frame(160_000,460);
                check(tick().isEmpty(),"normal measurement invalidated review");
                var receipt=engine.submit(answer.command(),this);
                check("applied".equals(receipt.status()),"fusion rejected review: "+receipt.reason());
                check(engine.relinkTrackSnapshot(trigger.targetId()).operatorNumber()==1,"original number not restored");
                check("duplicate".equals(engine.submit(answer.command(),this).status()),"duplicate merge");
            }
            // The next return has two retired fragments belonging to the same vessel.
            // Their historical crops must be present on both sides of the freshness check.
            var prior = trigger.candidateTrackId();
            queue.clear();
            trigger = null;
            frame(900_000,-1);
            for (int i=0; i<8 && trigger==null; i++) frame(160_000,520);
            check(trigger!=null,"second return missing");
            var third=sample(trigger,"third");
            var proof=third.evidenceBundle();
            check(proof.advisoryTopology().containsKey(prior)
                    && !proof.hypothesis().candidates().contains(prior),"missing older fragment");
            check(engine.advisoryStillCurrent(trigger.targetId(),proof.hypothesis().id(),
                    proof.validUntilUs(),now,proof.advisoryTopology()),"candidate scope changed without new input");
            var currentVersions=new TreeMap<String,Long>();
            for (var member:proof.advisoryTopology().values())
                if (member.canonicalId()!=null) currentVersions.put(member.canonicalId(),member.entityVersion());
            check(currentVersions.equals(proof.entityVersions()),
                    "expected current owners "+currentVersions+" but froze "+proof.entityVersions());
            check(tick().isEmpty(),"unchanged identity with two retired fragments falsely expired");
            var h=proof.hypothesis();
            currentVersions.replaceAll((id,v)->v+1);
            check(!engine.reviewStillCurrent(trigger.targetId(),h.id(),h.generation(),h.candidateGraphEpoch(),
                    proof.validUntilUs(),now,currentVersions,proof.trackVersions()),"accepted changed owner version");
            var incomplete=new HashMap<>(proof.advisoryTopology());
            incomplete.remove(prior);
            check(!engine.advisoryStillCurrent(trigger.targetId(),proof.hypothesis().id(),
                    proof.validUntilUs(),now,incomplete),"accepted an incomplete proof");
            System.out.println("Local miss, fresh pair, three verdicts, owner restoration and multi-fragment freshness passed");
        }
    }

    private void competing() throws Exception {
        try (var endpoint = new cn.ship716.nav.agent.LiveVisualCheck.Endpoint()) {
            var input = sample(trigger,"two");
            var candidates = input.evidenceBundle().hypothesis().candidates();
            check(candidates.size()==2,"expected two owners: "+candidates);
            var left = candidates.get(0);
            var right = candidates.get(1);
            var disabled = endpoint.evaluate(input,config,false);
            check(endpoint.modelCalls==0 && disabled.command()==null
                    && !disabled.review().path("vlm_invoked").asBoolean(),"disabled model invoked");
            // The candidate graph can still list two owners after the physical
            // screen has excluded one. Do not wait for another failed sample.
            var b = input.evidenceBundle();
            var gated = new EvidenceBundle(b.scenarioId(),b.runId(),b.clipId(),b.targetId(),b.windowId(),
                    b.windowStartUs(),b.observedAtUs(),b.validUntilUs(),b.type(),b.hypothesis(),b.conflictComponent(),
                    b.crossModalConflict(),b.trackVersions(),b.entityVersions(),b.physics().stream()
                    .map(p -> !p.candidate().equals(left) ? p : new EvidenceBundle.Physics(left,false,"cannot_link",
                            null,null,null,p.gapUs())).toList(),b.crops(),b.radar(),b.advisoryTopology());
            var one = new ReviewInput(input.reviewId(),input.attemptId(),input.anomaly(),input.expiresAtUs(),
                    input.candidateVersions(),input.history(),input.rawRadar(),input.expectedEntityVersions(),
                    input.submissionBinding(),gated);
            endpoint.verdict="uninformative";
            var screened = endpoint.evaluate(one,config);
            check(endpoint.modelCalls==1 && screened.command()==null
                    && endpoint.lastPair.at("/candidate/track_id").asText().startsWith(right+"/frame/"),
                    "sole physical candidate blocked by stale graph: "+screened.review());
            endpoint.responses.put(left,"support");
            for (String other : List.of("uninformative","support","contradict")) {
                endpoint.responses.put(right,other);
                int before = endpoint.modelCalls;
                var answer=endpoint.evaluate(input,config);
                var facts = answer.review().at("/evidence/visual");
                check(facts.path("model_comparisons").size()==2 && endpoint.modelCalls>=before+2
                        && answer.review().path("vlm_invoked").asBoolean(),"missed rival: "+answer.review());
                if (!"contradict".equals(other)) {
                    check(answer.command()==null,"ambiguous support merged");
                    if ("support".equals(other))
                        check(facts.at("/history_comparison/possible_duplicate").asBoolean()
                                && endpoint.modelCalls==before+3,"missing historical comparison: "+facts);
                    continue;
                }
                check(answer.command()!=null && left.equals(answer.command().candidateTrackId()),
                        "decisive review failed: "+answer.review());
                var receipt=engine.submit(answer.command(),this);
                check("applied".equals(receipt.status()),"authority: "+receipt.reason());
                check(engine.relinkTrackSnapshot(trigger.targetId()).operatorNumber()==1,"wrong owner");
            }
            System.out.println("Competing candidates: partial, ambiguous and decisive comparisons passed");
        }
    }

    private void earlyReview() throws Exception {
        long start = now;
        var pending = new Pending(trigger,"pair",now+config.relinkReviewLeaseUs,0,null,
                engine.relinkEvidenceGeneration(trigger.targetId()));
        var item = restore(lane.freezeRelink(pending,engine));
        var input = item.frozen();
        check(FastLaneFusionFunction.relationalCropsReady(input.evidenceBundle())
                && input.candidateVersions().containsKey(trigger.candidateTrackId()),
                "missing historical owner on trigger after serialization");
        var binding = engine.relinkTrackSnapshot(trigger.targetId());
        var req = new ReviewInput(input.reviewId(),item.attempt(),trigger,input.expiresAtUs(),
                input.candidateVersions(),input.history(),input.rawRadar(),input.expectedEntityVersions(),
                binding,input.evidenceBundle());
        try (var endpoint = new cn.ship716.nav.agent.LiveVisualCheck.Endpoint()) {
            endpoint.confidence=.64;
            check(endpoint.evaluate(req,config).command()==null,"admitted low support");
            endpoint.confidence=.65;
            var answer=endpoint.evaluate(req,config);
            check(endpoint.modelCalls==2 && answer.command()!=null,"pair did not reach review: "+answer.review());
            long availableMs = endpoint.lastPair.path("budget_ms").asLong();
            check(availableMs > 5000 && availableMs <= config.relinkReviewLeaseUs / 1000,
                    "pair did not receive the live review budget: " + availableMs);
            for (int i=0;i<17;i++) frame(160_000,460);
            check(now-start > config.liveIdentityWaitUs && engine.relinkTrackSnapshot(trigger.targetId()).operatorNumber()==0,
                    "number granted before reply");
            var receipt=engine.submit(answer.command(),this);
            check("applied".equals(receipt.status()),"model pair rejected: "+receipt.reason());
            check(engine.relinkTrackSnapshot(trigger.targetId()).operatorNumber()==1,"failed to recover original number");
            System.out.println("Early pair survived snapshot, old deadline and model threshold checks");
        }
    }

    public static void main(String[] args) throws Exception {
        new LiveReviewRecoveryCheck(false,true).earlyReview();
        new LiveReviewRecoveryCheck().onlineVisualPolicy();
        new LiveReviewRecoveryCheck(true).competing();
        new LiveReviewRecoveryCheck().escalate();
        new LiveReviewRecoveryCheck().gpuOnly(true);
        new LiveReviewRecoveryCheck().gpuOnly(false);
        new LiveReviewRecoveryCheck().verify();
    }
    public void tracks(FrameTracks frame) {}
    public void relinkReview(AnomalyEvent event) { if (trigger == null) trigger = event; }
    public void urgent(FastSinkEvent event) {}
    public void anomaly(AnomalyEvent event) {}
    public void update(SlowSinkEvent event) {}
}
