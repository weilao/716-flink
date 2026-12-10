package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.DetectionBox;
import cn.ship716.nav.contract.FusionConfig;
import cn.ship716.nav.contract.RadarPoint;
import cn.ship716.nav.contract.RadarSweepEvent;
import cn.ship716.nav.contract.RadarTargetObservation;
import cn.ship716.nav.contract.EntityIdentity.TrackPhase;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

import static cn.ship716.nav.contract.RadarTargetObservation.Status.*;

/** Sparse bipartite ownership for a sweep. An ambiguous edge removes the entire subcluster from exclusive assignment. */
final class RadarFootprintAssociation implements Serializable {
    private static final double MIN_EXCLUSIVE_GEOMETRY_FRACTION = 0.50;
    private static final double NO_ASSOCIATION_COST = 0.90;
    private static final long MAX_HISTORY_GAP_US = 300_000;
    private static final int MAX_CELLS_PER_TRACK = 128;
    private record Cell(int range, int bearing) implements Serializable {}
    private record Signature(double range, double bearing, Double radialSpeed) implements Serializable {}

    private Map<String, Map<Cell, Signature>> preceding = Map.of();
    private Map<String, Map<Cell, Signature>> current = new HashMap<>();
    private long sweepUs = Long.MIN_VALUE;
    private final Map<Integer, String> exclusiveOwner = new HashMap<>();
    private final Map<String, Long> renewedOccupancy = new HashMap<>();

    void associate(RadarSweepEvent sweep, List<FrameTracks.Observation> tracks,
                   List<RadarBoxClusterer.Cluster> clusters, List<RadarBackgroundModel.Assessment> assessments,
                   RadarBackgroundModel background, FusionConfig config) {
        if (sweep.eventTimeUs() < sweepUs || tracks.isEmpty()) return;
        if (sweep.eventTimeUs() != sweepUs) {
            preceding = sweep.eventTimeUs() - sweepUs > MAX_HISTORY_GAP_US || sweepUs == Long.MIN_VALUE
                    ? Map.of() : current;
            current = new HashMap<>();
            sweepUs = sweep.eventTimeUs();
            exclusiveOwner.clear();
            renewedOccupancy.clear();
        }
        List<RadarPoint> points = sweep.points();
        var rows = tracks.stream().map(Row::new).toList();
        var primaryClaims = new HashMap<Integer, String>();
        for (var row : rows) if (row.primary != null && row.primary.radarSweepTimeUs() == sweepUs) {
            row.primaryRef = ref(sweepUs, row.primary.pointIndices(), "primary");
            if (row.trusted) for (int point : row.primary.pointIndices())
                primaryClaims.merge(point, row.id, (a, b) -> a.equals(b) ? a : "");
        }
        var edges = new int[points.size()];
        Arrays.fill(edges, -1);
        for (int i = 0; i < points.size(); i++) {
            RadarPoint point = points.get(i);
            if (!point.inImageFov() || !Double.isFinite(point.rangeM()) || point.rangeM() <= 0
                    || point.rangeM() > config.maximumRadarRangeM || !Double.isFinite(point.azimuthDeg())
                    || !Double.isFinite(point.powerDb()) || point.powerDb() < config.minimumRadarPower) continue;
            for (int j = 0; j < rows.size(); j++) {
                if (!contains(rows.get(j).box, point)) continue;
                if (edges[i] == -1) edges[i] = j;
                else {
                    edges[i] = -2;
                    break;
                }
            }
        }
        boolean[] clustered = new boolean[points.size()];
        for (var cluster : clusters) {
            for (int index : cluster.pointIndices()) clustered[index] = true;
            assign(sweep, rows, cluster.pointIndices(), edges, primaryClaims, assessments, cluster, config);
        }
        for (int i = 0; i < points.size(); i++) if (!clustered[i] && edges[i] >= 0) {
            // Preserve sparse returns as fine cells. They use the same exclusivity and soft cost gates.
            assign(sweep, rows, List.of(i), edges, primaryClaims, assessments, null, config);
        }
        for (int i = 0; i < rows.size(); i++) {
            Row row = rows.get(i);
            if (row.members.isEmpty() && row.primaryRef == null) continue;
            List<Integer> indices = List.copyOf(row.points);
            var status = indices.isEmpty() ? (row.shared ? shared_unresolved : unresolved) : exclusive;
            boolean trustedReference = row.trusted && row.primaryRef != null && row.primary.pointIndices().stream()
                    .allMatch(index -> !row.disputed.contains(index));
            Double range = trustedReference ? Double.valueOf(row.primary.rangeM()) : row.corroboratedRange;
            Long lastReturn = trustedReference ? row.observation.snapshot().coverage().radar().observationTimeUs()
                    : range == null ? null : Long.valueOf(sweepUs);
            var footprint = new RadarTargetObservation(sweepUs, status, row.primaryRef, row.members, indices,
                    covariance(points, indices), lastReturn, range);
            tracks.set(i, row.observation.withRadarTarget(footprint));
            if (row.observation.track().trackPhase() == TrackPhase.CONFIRMED && row.measured && range != null
                    && !indices.isEmpty() && renewedOccupancy.putIfAbsent(row.id, sweepUs) == null) {
                background.confirmFootprint(row.id, sweep, indices);
            }
        }
    }

    private void assign(RadarSweepEvent sweep, List<Row> rows, List<Integer> indices, int[] edges,
                        Map<Integer, String> primaryClaims, List<RadarBackgroundModel.Assessment> assessments,
                        RadarBoxClusterer.Cluster cluster, FusionConfig config) {
        var components = new TreeSet<Integer>();
        boolean shared = false;
        var projected = new ArrayList<Integer>();
        for (int point : indices) {
            int edge = edges[point];
            if (edge == -2) {
                shared = true;
                RadarPoint p = sweep.points().get(point);
                for (int i = 0; i < rows.size(); i++) if (contains(rows.get(i).box, p)) components.add(i);
            } else if (edge >= 0) {
                components.add(edge);
                projected.add(point);
            }
        }
        if (components.isEmpty()) return;
        String ref = ref(sweep.eventTimeUs(), indices, cluster == null ? "cell" : "subcluster");
        Row row = rows.get(components.first());
        shared |= components.size() > 1 || indices.stream().anyMatch(index ->
                incompatibleOwner(primaryClaims.get(index), row.id) || incompatibleOwner(exclusiveOwner.get(index), row.id));
        if (shared) {
            for (int owner : components) {
                Row contender = rows.get(owner);
                contender.members.add(new RadarTargetObservation.Subcluster(ref, shared_unresolved, indices));
                contender.disputed.addAll(indices);
                contender.shared = true;
            }
            for (var contender : rows) if (contender.primary != null
                    && contender.primary.pointIndices().stream().anyMatch(indices::contains)) contender.disputed.addAll(indices);
            return;
        }
        if (!row.measured || projected.size() < indices.size() * MIN_EXCLUSIVE_GEOMETRY_FRACTION) return;
        var point = sweep.points().get(projected.get(0));
        var signature = cluster == null ? new Signature(point.rangeM(), point.azimuthDeg(), rate(point, config))
                : new Signature(cluster.rangeM(), cluster.bearingDeg(),
                    config.calibratedCompensatedRadialVelocity ? cluster.compVelocityMps() : null);
        double clutter = projected.stream().mapToDouble(i -> assessments.get(i).backgroundProbability()).average().orElse(0);
        double backgroundCost = config.suppressPersistentRadarBackground ? clutter : 0;
        boolean primaryMatches = row.trusted && row.primary != null &&
                indices.stream().anyMatch(row.primary.pointIndices()::contains);
        if (radialConflict(row.primary, cluster, config)
                || (!primaryMatches && backgroundCost >= NO_ASSOCIATION_COST)) return;
        boolean stable = consistent(preceding.get(row.id), signature, config);
        var cells = current.computeIfAbsent(row.id, ignored -> new HashMap<>());
        if (cells.size() < MAX_CELLS_PER_TRACK) cells.putIfAbsent(cell(signature), signature);
        boolean anchored = row.trusted && row.primary != null && row.primary.bearingDeg() != null
                && extentCompatible(row, signature, config);
        if (!primaryMatches && !anchored && !stable) {
            row.members.add(new RadarTargetObservation.Subcluster(ref, unresolved, projected));
            return;
        }
        for (int index : indices) exclusiveOwner.putIfAbsent(index, row.id);
        row.points.addAll(projected);
        row.members.add(new RadarTargetObservation.Subcluster(ref, exclusive, projected));
        if (cluster != null && stable && clutter < 0.5 && row.corroboratedRange == null)
            row.corroboratedRange = signature.range();
    }

    private static boolean extentCompatible(Row row, Signature candidate, FusionConfig config) {
        // A projected fragment can extend a known anchor by radar resolution. Elongated
        // silhouettes admit a bounded larger span, without changing local-cluster width.
        double aspect = (row.box.x2() - row.box.x1()) / Math.max(1, row.box.y2() - row.box.y1());
        double extent = Math.min(18, Math.max(2, config.clusterWidthM * Math.max(1, aspect) + .03 * row.primary.rangeM()));
        var anchor = new Signature(row.primary.rangeM(), row.primary.bearingDeg(),
                config.calibratedCompensatedRadialVelocity ? row.primary.compVelocityMps() : null);
        return distance(anchor, candidate) <= extent && compatibleRate(anchor, candidate, config);
    }

    private static boolean consistent(Map<Cell, Signature> history, Signature point, FusionConfig config) {
        if (history == null) return false;
        Cell cell = cell(point);
        for (int dr = -1; dr <= 1; dr++) for (int da = -1; da <= 1; da++) {
            var candidate = history.get(new Cell(cell.range + dr, Math.floorMod(cell.bearing + da, 240)));
            if (candidate != null && distance(candidate, point) <= Math.max(2.0, point.range * .027)
                    && compatibleRate(candidate, point, config)) return true;
        }
        return false;
    }

    private static Cell cell(Signature s) {
        return new Cell((int) Math.floor(s.range / 2), Math.floorMod((int) Math.floor(s.bearing / 1.5), 240));
    }

    private static double distance(Signature a, Signature b) {
        double angle = Math.toRadians(Math.IEEEremainder(a.bearing - b.bearing, 360));
        return Math.hypot(a.range - b.range, 2 * Math.sqrt(a.range * b.range) * Math.sin(angle / 2));
    }

    private static boolean compatibleRate(Signature a, Signature b, FusionConfig config) {
        return a.radialSpeed == null || b.radialSpeed == null || !Double.isFinite(a.radialSpeed) || !Double.isFinite(b.radialSpeed)
                || Math.abs(a.radialSpeed - b.radialSpeed) <= 4 * Math.sqrt(2) * config.radialSpeedErrorMps;
    }

    private static Double rate(RadarPoint point, FusionConfig config) {
        return config.calibratedCompensatedRadialVelocity && Double.isFinite(point.compVelocityMps())
                ? point.compVelocityMps() : null;
    }

    private static boolean radialConflict(RadarBoxClusterer.Cluster anchor, RadarBoxClusterer.Cluster candidate,
                                          FusionConfig config) {
        if (!config.calibratedCompensatedRadialVelocity || anchor == null || candidate == null
                || anchor.compVelocityMps() == null || candidate.compVelocityMps() == null) return false;
        double sigma = config.radialSpeedErrorMps * Math.sqrt(2);
        return Math.abs(anchor.compVelocityMps() - candidate.compVelocityMps()) > 4 * sigma;
    }

    private static boolean incompatibleOwner(String established, String proposed) {
        return established != null && !established.equals(proposed);
    }

    private static boolean contains(DetectionBox box, RadarPoint p) {
        return box != null && p.u() >= box.x1() && p.u() <= box.x2() && p.v() >= box.y1() && p.v() <= box.y2();
    }

    private static String ref(long time, List<Integer> members, String prefix) {
        return prefix + "/" + time + "/" + members.stream().min(Integer::compare).orElse(-1);
    }

    private static RadarTargetObservation.FootprintCovariance covariance(List<RadarPoint> points, List<Integer> indices) {
        if (indices.isEmpty()) return null;
        double x = 0, z = 0, xx = 0, xz = 0, zz = 0;
        for (int i : indices) {
            RadarPoint point = points.get(i);
            double theta = Math.toRadians(point.azimuthDeg());
            double px = point.rangeM() * Math.sin(theta), pz = point.rangeM() * Math.cos(theta);
            x += px;
            z += pz;
            xx += px * px;
            xz += px * pz;
            zz += pz * pz;
        }
        double n = indices.size();
        return new RadarTargetObservation.FootprintCovariance(Math.max(0, xx / n - (x / n) * (x / n)),
                xz / n - (x / n) * (z / n), Math.max(0, zz / n - (z / n) * (z / n)));
    }

    private static final class Row {
        final FrameTracks.Observation observation;
        final String id;
        final boolean measured, trusted;
        final DetectionBox box;
        final RadarBoxClusterer.Cluster primary;
        final List<RadarTargetObservation.Subcluster> members = new ArrayList<>();
        final TreeSet<Integer> points = new TreeSet<>(), disputed = new TreeSet<>();
        boolean shared;
        String primaryRef;
        Double corroboratedRange;

        Row(FrameTracks.Observation observation) {
            this.observation = observation;
            id = observation.track().targetId();
            var snapshot = observation.snapshot();
            measured = snapshot.measuredBox() != null;
            box = measured ? snapshot.measuredBox().box() : snapshot.predictedBox() == null ? null : snapshot.predictedBox().box();
            primary = observation.cluster();
            var coverage = snapshot.coverage().radar();
            trusted = coverage.usable() || "reused_sweep".equals(coverage.rejectionReason());
        }
    }
}
