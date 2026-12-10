package cn.ship716.nav.fusion;



import cn.ship716.nav.contract.DetectionBox;

import cn.ship716.nav.contract.FusionConfig;

import cn.ship716.nav.contract.RadarPoint;

import cn.ship716.nav.contract.RadarSweepEvent;

import java.io.Serializable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;

import java.util.Comparator;

import java.util.List;

import java.util.function.ToDoubleFunction;



public final class RadarBoxClusterer {

    public record Cluster(long radarSweepTimeUs, double rangeM, int pointCount, double widthM,

                          Double dopplerMps, Double compVelocityMps, Double u, Double v,
                          Double bearingDeg, Double powerDb, List<Integer> pointIndices,
                          Double minRangeM, Double maxRangeM, Double centerXM, Double centerZM,
                          Double compactnessM, Double rangeVarianceM2, Double quality,
                          Double backgroundProbability, String source) implements Serializable {
        public Cluster {
            pointIndices = pointIndices == null ? List.of() : List.copyOf(pointIndices);
        }

        public Cluster(long radarSweepTimeUs, double rangeM, int pointCount, double widthM,
                       Double dopplerMps, Double compVelocityMps, Double u, Double v,
                       Double bearingDeg, Double powerDb, List<Integer> pointIndices) {
            this(radarSweepTimeUs, rangeM, pointCount, widthM, dopplerMps, compVelocityMps, u, v,
                    bearingDeg, powerDb, pointIndices, null, null, null, null, null, null, null, null,
                    "LEGACY_BOX_WINDOW");
        }

        public Cluster(long radarSweepTimeUs, double rangeM, int pointCount, double widthM,
                       Double dopplerMps, Double compVelocityMps, double u, double v) {
            this(radarSweepTimeUs, rangeM, pointCount, widthM, dopplerMps, compVelocityMps, u, v,
                    null, null, List.of());
        }

        public boolean valid(FusionConfig config) {

            return pointCount >= config.minimumClusterPoints && Double.isFinite(rangeM) && rangeM > 0

                    && rangeM <= config.maximumRadarRangeM && widthM >= 0 && widthM <= config.clusterWidthM;

        }

    }



    private final FusionConfig config;



    public RadarBoxClusterer(FusionConfig config) { this.config = config; }



    public Cluster cluster(DetectionBox box, RadarSweepEvent sweep) {

        var points = inBox(box, sweep);

        var best = preferred(windows(points, sweep, config.minimumClusterPoints), config.clusterPolicy);

        // Keep the original candidate-only result for callers that inspect invalid clusters.

        return best != null ? best : preferred(windows(points, sweep, 1), FusionConfig.ClusterPolicy.DOMINANT);

    }



    public List<Cluster> candidates(DetectionBox box, RadarSweepEvent sweep) {

        return windows(inBox(box, sweep), sweep, config.minimumClusterPoints);

    }



    static Cluster preferred(List<Cluster> candidates, FusionConfig.ClusterPolicy policy) {

        Cluster best = null;

        for (Cluster candidate : candidates) {

            if (policy == FusionConfig.ClusterPolicy.NEAREST_VALID) return candidate;

            if (best == null || candidate.pointCount() > best.pointCount()) best = candidate;

        }

        return best;

    }



    private record GridCell(int x, int z) {}
    record PolarPoint(IndexedPoint indexed, double x, double z) {}
    private record SeedNeighbor(int index, double distance) {}
    private static final double MAX_RADIUS_M = 4.0;

    public List<Cluster> clusterSweep(RadarSweepEvent sweep) {
        return clusterSweep(sweep, List.of(), false);
    }

    record SweepClusters(List<Cluster> shadow, List<Cluster> selected) {}
    record PreparedSweep(List<PolarPoint> points, List<List<Integer>> neighbors) {}
    record PreparedRadar(long eventTimeUs, PreparedSweep sweep, List<Cluster> shadow) {}

    /** Density clustering on the full polar sweep, with a bounded range-dependent radius. */
    public List<Cluster> clusterSweep(RadarSweepEvent sweep, List<RadarBackgroundModel.Assessment> background,
                                      boolean suppress) {
        if (sweep == null) return List.of();
        return clusterPrepared(prepareSweep(sweep), sweep.eventTimeUs(), assessments(background), suppress);
    }

    SweepClusters clusterSweepAndBackground(RadarSweepEvent sweep, List<RadarBackgroundModel.Assessment> background,
                                            boolean suppress) {
        var prepared = prepareSweep(sweep);
        var assessments = assessments(background);
        var shadow = clusterPrepared(prepared, sweep.eventTimeUs(), assessments, false);
        var selected = suppress ? clusterPrepared(prepared, sweep.eventTimeUs(), assessments, true) : shadow;
        return new SweepClusters(shadow, selected);
    }

    PreparedRadar prepareRadar(RadarSweepEvent sweep) {
        var prepared = prepareSweep(sweep);
        var shadow = clusterPrepared(prepared, sweep.eventTimeUs(), new HashMap<>(), false);
        return new PreparedRadar(sweep.eventTimeUs(), prepared, shadow);
    }

    SweepClusters clusterSweepAndBackground(PreparedRadar prepared, List<RadarBackgroundModel.Assessment> background,
                                            boolean suppress) {
        var assessments = assessments(background);
        var shadow = prepared.shadow().stream().map(cluster -> withBackground(cluster, assessments)).toList();
        boolean needsFiltering = suppress && background.stream()
                .anyMatch(row -> row.label().equals("PERSISTENT_BACKGROUND_CANDIDATE"));
        var selected = needsFiltering
                ? clusterPrepared(prepared.sweep(), prepared.eventTimeUs(), assessments, true) : shadow;
        return new SweepClusters(shadow, selected);
    }

    private static Cluster withBackground(Cluster cluster, HashMap<Integer, RadarBackgroundModel.Assessment> assessments) {
        return new Cluster(cluster.radarSweepTimeUs(), cluster.rangeM(), cluster.pointCount(), cluster.widthM(),
                cluster.dopplerMps(), cluster.compVelocityMps(), cluster.u(), cluster.v(),
                cluster.bearingDeg(), cluster.powerDb(), cluster.pointIndices(), cluster.minRangeM(),
                cluster.maxRangeM(), cluster.centerXM(), cluster.centerZM(), cluster.compactnessM(),
                cluster.rangeVarianceM2(), cluster.quality(), backgroundProbability(cluster.pointIndices(), assessments),
                cluster.source());
    }

    private static HashMap<Integer, RadarBackgroundModel.Assessment> assessments(
            List<RadarBackgroundModel.Assessment> background) {
        var result = new HashMap<Integer, RadarBackgroundModel.Assessment>();
        for (var assessment : background) result.put(assessment.pointIndex(), assessment);
        return result;
    }

    private PreparedSweep prepareSweep(RadarSweepEvent sweep) {
        var points = new ArrayList<PolarPoint>();
        var grid = new HashMap<GridCell, List<Integer>>();
        for (int index = 0; index < sweep.points().size(); index++) {
            var point = sweep.points().get(index);
            if (!qualifies(point)) continue;
            double theta = Math.toRadians(point.azimuthDeg());
            var polar = new PolarPoint(new IndexedPoint(index, point), point.rangeM() * Math.sin(theta),
                    point.rangeM() * Math.cos(theta));
            grid.computeIfAbsent(gridCell(polar), ignored -> new ArrayList<>()).add(points.size());
            points.add(polar);
        }
        var nearbyBuckets = new HashMap<GridCell, List<List<Integer>>>();
        for (var cell : grid.keySet()) {
            var buckets = new ArrayList<List<Integer>>(9);
            for (int dx = -1; dx <= 1; dx++) for (int dz = -1; dz <= 1; dz++) {
                var bucket = grid.get(new GridCell(cell.x + dx, cell.z + dz));
                if (bucket != null) buckets.add(bucket);
            }
            nearbyBuckets.put(cell, buckets);
        }
        var neighbors = new ArrayList<List<Integer>>(points.size());
        for (var point : points) {
            var nearby = new ArrayList<Integer>();
            for (var bucket : nearbyBuckets.get(gridCell(point))) {
                for (int index : bucket) {
                    var other = points.get(index);
                    double range = (point.indexed.point.rangeM() + other.indexed.point.rangeM()) / 2;
                    double radius = Math.max(1.65, Math.min(MAX_RADIUS_M, 1.05 + range * 0.015));
                    if (withinRadius(other.x - point.x, other.z - point.z, radius)) nearby.add(index);
                }
            }
            neighbors.add(nearby);
        }
        return new PreparedSweep(points, neighbors);
    }

    private List<Cluster> clusterPrepared(PreparedSweep sweep, long eventTimeUs,
                                          HashMap<Integer, RadarBackgroundModel.Assessment> assessments,
                                          boolean suppress) {
        var points = sweep.points();
        var neighbors = sweep.neighbors();
        // The background-suppressed pass uses the same geometric graph with blocked
        // returns removed. Seed rank and edge order match clustering the subset alone.
        var included = new boolean[points.size()];
        Arrays.fill(included, true);
        if (suppress) {
            for (int index = 0; index < points.size(); index++) {
                var assessment = assessments.get(points.get(index).indexed.index);
                included[index] = assessment == null
                        || !assessment.label().equals("PERSISTENT_BACKGROUND_CANDIDATE");
            }
        }
        var neighborCounts = new int[points.size()];
        for (int index = 0; index < points.size(); index++) {
            if (!included[index]) continue;
            if (!suppress) neighborCounts[index] = neighbors.get(index).size();
            else for (int neighbor : neighbors.get(index)) if (included[neighbor]) neighborCounts[index]++;
        }
        boolean[] assigned = new boolean[points.size()];
        var clusters = new ArrayList<Cluster>();
        var seeds = java.util.stream.IntStream.range(0, points.size()).filter(i -> included[i]).boxed()
                .sorted(Comparator.<Integer>comparingInt(i -> neighborCounts[i]).reversed()
                        .thenComparingDouble(i -> points.get(i).indexed.point.rangeM())
                        .thenComparingDouble(i -> points.get(i).indexed.point.azimuthDeg())).toList();
        for (int seed : seeds) {
            if (assigned[seed]) continue;
            var center = points.get(seed);
            var members = new ArrayList<Integer>();
            members.add(seed);
            // Grow around a local density peak while bounding the whole group, not just each edge.
            var candidates = new ArrayList<SeedNeighbor>();
            for (int index : neighbors.get(seed)) {
                if (index != seed && included[index] && !assigned[index])
                    candidates.add(new SeedNeighbor(index, distance(center, points.get(index))));
            }
            candidates.sort(Comparator.comparingDouble(SeedNeighbor::distance));
            for (var neighbor : candidates) {
                var candidate = points.get(neighbor.index());
                boolean fits = true;
                for (int member : members) {
                    if (!compatible(points.get(member), candidate)) {
                        fits = false;
                        break;
                    }
                }
                if (fits) members.add(neighbor.index());
            }
            if (members.size() < config.minimumClusterPoints) continue;
            members.forEach(i -> assigned[i] = true);
            clusters.add(summarizeSweep(members.stream().map(points::get).toList(), eventTimeUs, assessments));
        }
        clusters.sort(Comparator.comparingDouble(Cluster::rangeM).thenComparing(Cluster::bearingDeg));
        return List.copyOf(clusters);
    }

    static boolean withinRadius(double dx, double dz, double radius) {
        // Polar coordinates and radii here are bounded meter-scale values. Resolve
        // threshold ties using the reference computation to retain exact memberships.
        double squared = dx * dx + dz * dz;
        double threshold = radius * radius;
        double tolerance = 8 * Math.ulp(threshold);
        if (squared < threshold - tolerance) return true;
        if (squared > threshold + tolerance) return false;
        return Math.hypot(dx, dz) <= radius;
    }

    private static double distance(PolarPoint left, PolarPoint right) {
        return Math.hypot(left.x - right.x, left.z - right.z);
    }

    private boolean compatible(PolarPoint left, PolarPoint right) {
        return Math.abs(left.indexed.point.rangeM() - right.indexed.point.rangeM()) <= config.clusterWidthM
                && withinRadius(left.x - right.x, left.z - right.z, MAX_RADIUS_M);
    }

    private boolean qualifies(RadarPoint point) {
        return Double.isFinite(point.rangeM()) && point.rangeM() > 0 && point.rangeM() <= config.maximumRadarRangeM
                && Double.isFinite(point.azimuthDeg()) && Double.isFinite(point.powerDb())
                && point.powerDb() >= config.minimumRadarPower;
    }

    private static GridCell gridCell(PolarPoint point) {
        return new GridCell((int) Math.floor(point.x / MAX_RADIUS_M), (int) Math.floor(point.z / MAX_RADIUS_M));
    }

    private Cluster summarizeSweep(List<PolarPoint> group, long time,
                                   HashMap<Integer, RadarBackgroundModel.Assessment> assessments) {
        var points = group.stream().map(p -> p.indexed.point).toList();
        var projected = points.stream().filter(p -> p.inImageFov() && Double.isFinite(p.u()) && Double.isFinite(p.v())).toList();
        double range = median(points, RadarPoint::rangeM);
        double min = points.stream().mapToDouble(RadarPoint::rangeM).min().orElseThrow();
        double max = points.stream().mapToDouble(RadarPoint::rangeM).max().orElseThrow();
        double x = group.stream().mapToDouble(PolarPoint::x).average().orElseThrow();
        double z = group.stream().mapToDouble(PolarPoint::z).average().orElseThrow();
        double compactness = Math.sqrt(group.stream().mapToDouble(p -> Math.pow(p.x - x, 2) + Math.pow(p.z - z, 2))
                .average().orElseThrow());
        double spread = points.stream().mapToDouble(p -> Math.pow(p.rangeM() - range, 2)).average().orElseThrow();
        double variance = config.radarRangeErrorM * config.radarRangeErrorM + spread;
        double quality = (1 - Math.exp(-points.size() / 3.0)) / (1 + compactness);
        var indices = group.stream().map(p -> p.indexed.index).sorted().toList();
        Double background = backgroundProbability(indices, assessments);
        return new Cluster(time, range, points.size(), max - min, median(points, RadarPoint::dopplerMps),
                median(points, RadarPoint::compVelocityMps), median(projected, RadarPoint::u),
                median(projected, RadarPoint::v), Math.toDegrees(Math.atan2(x, z)), median(points, RadarPoint::powerDb),
                indices, min, max, x, z, compactness, variance, quality, background, "INDEPENDENT_RADAR");
    }

    private static Double backgroundProbability(List<Integer> indices,
                                                HashMap<Integer, RadarBackgroundModel.Assessment> assessments) {
        if (assessments.isEmpty()) return null;
        var average = indices.stream().filter(assessments::containsKey)
                .mapToDouble(index -> assessments.get(index).backgroundProbability()).average();
        return average.isPresent() ? average.getAsDouble() : null;
    }

    record IndexedPoint(int index, RadarPoint point) {}

    private List<IndexedPoint> inBox(DetectionBox box, RadarSweepEvent sweep) {

        if (sweep == null) return List.of();

        double xInset = (box.x2() - box.x1()) * config.boxInnerShrinkRatio / 2 - config.boxPaddingPx;

        double yInset = (box.y2() - box.y1()) * config.boxInnerShrinkRatio / 2 - config.boxPaddingPx;

        return java.util.stream.IntStream.range(0, sweep.points().size())
                .mapToObj(i -> new IndexedPoint(i, sweep.points().get(i)))
                .filter(entry -> {
                    var p = entry.point();
                    return p.inImageFov()

                && p.u() >= box.x1() + xInset && p.u() <= box.x2() - xInset

                && p.v() >= box.y1() + yInset && p.v() <= box.y2() - yInset

                && Double.isFinite(p.rangeM()) && p.rangeM() > 0 && p.rangeM() <= config.maximumRadarRangeM

                && Double.isFinite(p.powerDb()) && p.powerDb() >= config.minimumRadarPower; })

                .sorted(Comparator.comparingDouble(entry -> entry.point().rangeM())).toList();

    }



    private List<Cluster> windows(List<IndexedPoint> points, RadarSweepEvent sweep, int minimumPoints) {

        var clusters = new java.util.LinkedHashSet<Cluster>();

        int previousEnd = 0;

        for (int start = 0, end = 0; start < points.size(); start++) {

            while (end < points.size() && points.get(end).point().rangeM() - points.get(start).point().rangeM() <= config.clusterWidthM) end++;

            // A window with the same right edge is already represented by its maximal superset.

            if (end > previousEnd && end - start >= minimumPoints) {

                clusters.add(summarize(points.subList(start, end), sweep.eventTimeUs()));

            }

            previousEnd = end;

        }

        return List.copyOf(clusters);

    }



    private static Cluster summarize(List<IndexedPoint> indexed, long time) {
        var points = indexed.stream().map(IndexedPoint::point).toList();

        return new Cluster(time, median(points, RadarPoint::rangeM), points.size(),

                points.get(points.size() - 1).rangeM() - points.get(0).rangeM(),

                median(points, RadarPoint::dopplerMps), median(points, RadarPoint::compVelocityMps),

                median(points, RadarPoint::u), median(points, RadarPoint::v),
                median(points, RadarPoint::azimuthDeg), median(points, RadarPoint::powerDb),
                indexed.stream().map(IndexedPoint::index).toList());

    }



    private static Double median(List<RadarPoint> points, ToDoubleFunction<RadarPoint> field) {

        double[] values = points.stream().mapToDouble(field).filter(Double::isFinite).toArray();

        if (values.length == 0) return null;

        Arrays.sort(values);

        return (values[(values.length - 1) / 2] + values[values.length / 2]) / 2;

    }

}

