package cn.ship716.nav.agent;

import cn.ship716.nav.contract.FusionConfig;
import cn.ship716.nav.fusion.EvidenceRingBuffer.Evidence;
import cn.ship716.nav.fusion.LateRadarAssociation;
import cn.ship716.nav.fusion.ReviewInput;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;

public final class MotionProjectionTool {
    public record Check(boolean feasible, String reason, long dtUs, Double displacementResidualPx,
                        Double envelopePx, Double scaleRatio, Double radialResidualM,
                        Double radialVelocityResidualMps, Double projectionResidualPx, double physicsScore) {}
    public record CandidateResult(String candidateId, boolean qualified, String hardGateReason,
                                  double jointScore, Check check, List<String> evidenceRefs) {
        public CandidateResult { evidenceRefs = List.copyOf(evidenceRefs); }
    }
    public record Ranking(String windowId, long toolLatencyMs, List<CandidateResult> results,
                          List<String> hardGates, CandidateResult first, CandidateResult second,
                          double topMargin, List<String> evidenceRefs) {
        public Ranking { results=List.copyOf(results); hardGates=List.copyOf(hardGates); evidenceRefs=List.copyOf(evidenceRefs); }
    }

    public LateRadarAssociation.Match lateRadar(ReviewInput input, List<Evidence> history, FusionConfig config) {
        return LateRadarAssociation.uniqueCloseMatch(input.anomaly().radarSweep(), history, config);
    }

    public Check check(Evidence query, Evidence previous, FusionConfig cfg) {
        return check(query, previous, cfg, 0, 0);
    }

    public Check check(Evidence query, Evidence previous, FusionConfig cfg, double egoDxPx, double egoDyPx) {
        if (query == null || previous == null || query.bbox() == null || previous.bbox() == null)
            return reject("missing_observed_box", 0);
        var q=query.track(); var p=previous.track();
        long dtUs=q.eventTimeUs()-p.eventTimeUs();
        if (dtUs <= 0 || dtUs > cfg.maxOcclusionGapUs) return reject("occlusion_gap",dtUs);
        if (query.bbox().classId() >= 0 && previous.bbox().classId() >= 0
                && query.bbox().classId()!=previous.bbox().classId()) return reject("class_mismatch",dtUs);
        double dt=dtUs/1_000_000.0;
        var qb=query.bbox(); var pb=previous.bbox();
        double qx=(qb.x1()+qb.x2())/2, qy=(qb.y1()+qb.y2())/2;
        double px=(pb.x1()+pb.x2())/2, py=(pb.y1()+pb.y2())/2;
        double dx=qx-px-egoDxPx, dy=qy-py-egoDyPx;
        double projected=Math.hypot(dx-p.velocityX()*dt,dy-p.velocityY()*dt);
        double rawDisplacement=Math.hypot(qx-px,qy-py);
        double displacement=Math.min(rawDisplacement,Math.min(Math.hypot(dx,dy),projected));
        double speedPx=Math.hypot(p.velocityX(),p.velocityY());
        double calibratedBase=Math.max(cfg.centerGatePx, Math.max(cfg.radarProjectionGatePx, 1));
        double uncertainty=Math.sqrt(Math.max(0,cfg.kalmanR))*2.0;
        double envelope=(calibratedBase + Math.max(speedPx, cfg.maxImageSpeedPxPerSecond)*dt
                + 0.5*cfg.maxRadialAccelerationMps2*dt*dt*calibratedBase/Math.max(1,cfg.maximumRadarRangeM) + uncertainty)
                * cfg.relinkPhysicalEnvelopeMultiplier;
        double imageDiagonal = Math.hypot(cfg.frameWidthPx, cfg.frameHeightPx);
        envelope=Math.min(envelope, Math.max(cfg.relinkMaxProjectionResidualPx*4, imageDiagonal)
                * cfg.relinkPhysicalEnvelopeMultiplier);
        double scale = scaleArea(query, cfg) / Math.max(1e-9, scaleArea(previous, cfg));
        var qr="valid".equals(query.radarStatus())?query.cluster():null;
        var pr="valid".equals(previous.radarStatus())?previous.cluster():null;
        Double projection = projectionResidual(qr, qx, qy);
        Double priorProjection = projectionResidual(pr, px, py);
        if (priorProjection != null) projection = projection == null ? priorProjection : Math.max(projection, priorProjection);
        Double range=null, radial=null;
        if(pr!=null&&qr!=null){
            double radarDt=(qr.radarSweepTimeUs()-pr.radarSweepTimeUs())/1_000_000.0;
            Double pv=velocity(previous),qv=velocity(query);
            if (pv != null && qv != null) radial = Math.abs(qv - pv);
            if (cfg.calibratedCompensatedRadialVelocity && pv != null) {
                range = Math.abs(qr.rangeM() - pr.rangeM() - pv * radarDt);
            } else {
                range = Math.max(0, Math.abs(qr.rangeM() - pr.rangeM()) - 2.2 * Math.max(0, radarDt));
            }
        }
        double projectionLimit=Math.max(cfg.relinkMaxProjectionResidualPx,0.55*Math.max(qb.x2()-qb.x1(),pb.x2()-pb.x1()));
        String gate=null;
        if(displacement>envelope) gate="unreachable_envelope";
        else if(radial!=null && radial>Math.max(3*cfg.radialSpeedErrorMps, cfg.maxRadialAccelerationMps2*dt+cfg.radialSpeedErrorMps)) gate="velocity_counter_evidence";
        else if ((scale < .06 || scale > 16) && !truncatedScale(query, previous, cfg, displacement, envelope))
            gate="box_scale";
        else if(range!=null && range>cfg.maxRangeUncertaintyM+cfg.radarRangeErrorM*3) gate="radial_range";
        else if(projection!=null&&projection>projectionLimit) gate="radar_projection";
        double radialPenalty=radial==null?0.25:Math.min(1,radial/Math.max(1,cfg.maxRadialAccelerationMps2*dt+cfg.radialSpeedErrorMps));
        double rangePenalty=range==null?0.25:Math.min(1,range/Math.max(1,cfg.maxRangeUncertaintyM));
        double projectionPenalty=projection==null?0.25:Math.min(1,projection/projectionLimit);
        double score=gate==null?Math.max(0,Math.min(1,1-0.45*displacement/Math.max(1,envelope)
                -0.15*Math.abs(Math.log(scale))/Math.log(1/0.12)-0.2*radialPenalty
                -0.1*rangePenalty-0.1*projectionPenalty)):0;
        return new Check(gate==null,gate==null?"ok":gate,dtUs,displacement,envelope,scale,range,radial,projection,score);
    }

    private static boolean truncatedScale(Evidence query, Evidence previous, FusionConfig cfg,
                                          double displacement, double envelope) {
        return displacement < envelope * .4 && (clipped(query, cfg) || clipped(previous, cfg));
    }

    private static boolean clipped(Evidence e, FusionConfig cfg) {
        var box = e.bbox();
        return box.x1() <= 2 || box.y1() <= 2 || box.x2() >= cfg.frameWidthPx - 2 || box.y2() >= cfg.frameHeightPx - 2;
    }

    private static double scaleArea(Evidence evidence, FusionConfig cfg) {
        var box = evidence.bbox();
        var track = evidence.track();
        double width = box.x2() - box.x1();
        double height = box.y2() - box.y1();
        if (track.age() >= 3) {
            // The image filter downweights clipped measurements. Its extent carries prior geometry
            // on the clipped axis while the measured box still anchors displacement and radar.
            if ((box.x1() <= 2 || box.x2() >= cfg.frameWidthPx - 2)
                    && Double.isFinite(track.width()) && track.width() <= cfg.frameWidthPx) {
                width = Math.max(width, track.width());
            }
            if ((box.y1() <= 2 || box.y2() >= cfg.frameHeightPx - 2)
                    && Double.isFinite(track.height()) && track.height() <= cfg.frameHeightPx) {
                height = Math.max(height, track.height());
            }
        }
        return width * height;
    }

    public Ranking rank(String windowId, long toolLatencyMs, Evidence query, List<Evidence> candidates, FusionConfig cfg) {
        return rank(windowId, toolLatencyMs, query, candidates, cfg, Map.of());
    }

    Ranking rank(String windowId, long toolLatencyMs, Evidence query, List<Evidence> candidates, FusionConfig cfg,
                 Map<String, Check> authoritativeChecks) {
        long started=System.nanoTime();
        List<CandidateResult> results=new ArrayList<>();
        List<String> refs=new ArrayList<>();
        if(candidates!=null) for(Evidence e:candidates){
            if(e==null||e.track()==null) continue;
            String id=e.track().targetId();
            Check c=authoritativeChecks.containsKey(id) ? authoritativeChecks.get(id) : check(query,e,cfg);
            List<String> er=new ArrayList<>();
            if(e.frameRef()!=null&&!e.frameRef().isBlank()) er.add(e.frameRef());
            er.add("track:"+e.track().canonicalTrackId()+"@"+e.track().eventTimeUs());
            String gate=c.feasible()?null:c.reason();
            double score=c.feasible()?c.physicsScore()*cfg.relinkPhysicsWeight/(cfg.relinkPhysicsWeight+cfg.relinkVisualWeight):0;
            results.add(new CandidateResult(id,c.feasible(),gate,score,c,er)); refs.addAll(er);
        }
        results.sort(Comparator.comparing(CandidateResult::qualified).reversed().thenComparing(Comparator.comparingDouble(CandidateResult::jointScore).reversed()));
        CandidateResult first=results.stream().filter(CandidateResult::qualified).findFirst().orElse(null);
        CandidateResult second=results.stream().filter(CandidateResult::qualified).skip(1).findFirst().orElse(null);
        double margin=first==null?0:first.jointScore()-(second==null?0:second.jointScore());
        List<String> gates=results.stream().filter(r->!r.qualified()).map(r->r.candidateId()+":"+r.hardGateReason()).toList();
        long elapsed=(System.nanoTime()-started)/1_000_000;
        return new Ranking(windowId,Math.max(toolLatencyMs,elapsed),results,gates,first,second,margin,refs.stream().distinct().toList());
    }

    private static Double projectionResidual(cn.ship716.nav.fusion.RadarBoxClusterer.Cluster cluster, double x, double y) {
        if (cluster == null || cluster.u() == null || cluster.v() == null
                || !Double.isFinite(cluster.u()) || !Double.isFinite(cluster.v())) return null;
        return Math.hypot(cluster.u() - x, cluster.v() - y);
    }

    private static Double velocity(Evidence e) {
        if(e==null||e.cluster()==null) return null;
        return e.cluster().compVelocityMps()!=null?e.cluster().compVelocityMps():e.cluster().dopplerMps();
    }
    private static Check reject(String reason,long dtUs){return new Check(false,reason,dtUs,null,null,null,null,null,null,0);}
}
