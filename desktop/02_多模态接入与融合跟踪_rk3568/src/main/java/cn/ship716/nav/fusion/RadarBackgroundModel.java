package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.RadarPoint;
import cn.ship716.nav.contract.RadarSweepEvent;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Event-time polar-cell persistence estimator. It annotates points and never removes raw measurements. */
public final class RadarBackgroundModel implements Serializable {
    public record Assessment(int pointIndex, double backgroundProbability, String label,
                             double staticClutterProbability, double confirmedTargetOccupancy) implements Serializable {
        public Assessment(int pointIndex, double backgroundProbability, String label) {
            this(pointIndex, backgroundProbability, label, backgroundProbability, 0);
        }
    }

    private static final class Protection implements Serializable {
        long lastConfirmedUs;
        int vacantSweeps, movedSweeps;
    }

    private static final long MIN_PROTECTION_US = 1_500_000;
    private static final int RELEASE_SWEEPS = 5;
    private final Map<String, Map<Cell, Protection>> confirmed = new HashMap<>();
    private final Map<Cell, Double> protectedCells = new HashMap<>();

    /** Renew exact echo cells using a confirmed tracking identity and a distinct measured sweep. */
    void confirmFootprint(String track, RadarSweepEvent sweep, List<Integer> pointIndices) {
        if (sweep.eventTimeUs() != latestUs || pointIndices.isEmpty()) return;
        var footprint = confirmed.computeIfAbsent(track, ignored -> new HashMap<>());
        var measured = new java.util.HashSet<Cell>();
        for (int index : pointIndices) {
            var point = sweep.points().get(index);
            if (valid(point)) measured.add(cell(point));
        }
        for (var cell : measured) {
            var protection = footprint.computeIfAbsent(cell, ignored -> new Protection());
            protection.lastConfirmedUs = latestUs;
            protection.vacantSweeps = protection.movedSweeps = 0;
        }
        for (var entry : footprint.entrySet()) {
            if (!measured.contains(entry.getKey())) entry.getValue().movedSweeps++;
        }
    }

    private void updateProtection(java.util.Set<Cell> returns) {
        protectedCells.clear();
        for (var footprint : confirmed.values()) {
            for (var it = footprint.entrySet().iterator(); it.hasNext();) {
                var entry = it.next();
                var p = entry.getValue();
                boolean present = returns.contains(entry.getKey());
                p.vacantSweeps = present ? 0 : p.vacantSweeps + 1;
                int departure = Math.max(p.vacantSweeps, p.movedSweeps);
                boolean releasable = latestUs - p.lastConfirmedUs > MIN_PROTECTION_US;
                if (releasable && departure >= RELEASE_SWEEPS) {
                    it.remove();
                    continue;
                }
                double strength = releasable ? 1 - departure / (double) RELEASE_SWEEPS : 1;
                var cell = entry.getKey();
                for (int dr = -1; dr <= 1; dr++) for (int da = -1; da <= 1; da++) {
                    var nearby = new Cell(cell.rangeBin + dr, Math.floorMod(cell.azimuthBin + da, 240));
                    protectedCells.merge(nearby, strength, Math::max);
                }
            }
        }
        confirmed.values().removeIf(Map::isEmpty);
    }

    private record Cell(int rangeBin, int azimuthBin) implements Serializable {}

    private static final class State implements Serializable {
        int observations;
        long firstUs;
        long lastUs;
        double intensityMean;
        double intensityVariance;
        double occupancy;
        boolean intensityKnown;
        long lastSweep;
    }

    private static final double RANGE_BIN_M = 2.0;
    private static final double AZIMUTH_BIN_DEG = 1.5;
    private static final long FORGET_AFTER_US = 60_000_000L;
    private static final long PERSISTENCE_US = 2_000_000L;
    private static final int MIN_OBSERVATIONS = 12;
    private static final double LABEL_THRESHOLD = 0.72;

    private final Map<Cell, State> cells = new HashMap<>();
    private long sweepNumber;
    private List<Assessment> lastAssessment = List.of();
    private long latestUs = Long.MIN_VALUE;

    public synchronized List<Assessment> observe(RadarSweepEvent sweep) {
        return observe(sweep, point -> false);
    }

    public synchronized List<Assessment> observe(RadarSweepEvent sweep, java.util.function.Predicate<RadarPoint> protectedReturn) {
        if (sweep == null || sweep.eventTimeUs() < latestUs) return List.of();
        if (sweep.eventTimeUs() == latestUs) return lastAssessment;
        latestUs = sweep.eventTimeUs();
        // Score against the preceding sweeps, then update once per occupied cell. Empty scans
        // contribute negative evidence via sweep ordinals, without scanning the entire grid.
        sweepNumber++;
        if (!confirmed.isEmpty() || !protectedCells.isEmpty()) {
            var returns = new java.util.HashSet<Cell>();
            for (var point : sweep.points()) if (valid(point)) returns.add(cell(point));
            updateProtection(returns);
        }
        var result = assessOnly(sweep, protectedReturn);
        Map<Cell, List<Double>> occupied = new HashMap<>();
        for (var point : sweep.points()) {
            if (!valid(point) || protectedCells.getOrDefault(cell(point), 0.0) > 0 || protectedReturn.test(point)) continue;
            var powers = occupied.computeIfAbsent(cell(point), ignored -> new ArrayList<>());
            if (finitePower(point.powerDb())) powers.add(point.powerDb());
        }
        for (var entry : occupied.entrySet()) {
            State state = cells.computeIfAbsent(entry.getKey(), ignored -> new State());
            if (state.observations == 0 || latestUs - state.lastUs > PERSISTENCE_US) {
                state.firstUs = latestUs;
                state.observations = 0;
                state.occupancy = 0;
                state.intensityKnown = false;
                state.intensityVariance = 0;
            }
            state.occupancy = occupancyAt(state, sweepNumber - 1);
            state.occupancy += (1 - state.occupancy) * 0.16;
            var powers = entry.getValue();
            if (!powers.isEmpty()) {
                powers.sort(Double::compare);
                double power = powers.get(powers.size() / 2);
                if (!state.intensityKnown) state.intensityMean = power;
                double delta = Math.max(-6, Math.min(6, power - state.intensityMean));
                state.intensityMean += 0.08 * delta;
                state.intensityVariance = 0.92 * (state.intensityVariance + 0.08 * delta * delta);
                state.intensityKnown = true;
            }
            state.observations++;
            state.lastUs = latestUs;
            state.lastSweep = sweepNumber;
        }
        cells.entrySet().removeIf(entry -> latestUs - entry.getValue().lastUs > FORGET_AFTER_US);
        lastAssessment = result;
        return result;
    }

    private List<Assessment> assessOnly(RadarSweepEvent sweep, java.util.function.Predicate<RadarPoint> protectedReturn) {
        List<Assessment> result = new ArrayList<>(sweep.points().size());
        for (int i = 0; i < sweep.points().size(); i++) {
            RadarPoint point = sweep.points().get(i);
            if (!valid(point)) {
                result.add(new Assessment(i, 0, "INVALID"));
                continue;
            }
            var cell = cell(point);
            State state = cells.get(cell);
            var assessment = state == null ? new Assessment(i, 0, "FOREGROUND_OR_UNKNOWN")
                    : assessment(i, point, state, sweep.eventTimeUs(), sweepNumber - 1);
            double occupancy = protectedCells.getOrDefault(cell, 0.0);
            boolean supported = state != null && protectedReturn.test(point);
            result.add(occupancy == 0 && !supported ? assessment : new Assessment(i,
                    supported ? 0 : assessment.backgroundProbability() * (1 - occupancy),
                    "TRACK_SUPPORTED_FOREGROUND", assessment.backgroundProbability(), occupancy));
        }
        return List.copyOf(result);
    }

    private static double occupancyAt(State state, long ordinal) {
        return state.occupancy * Math.pow(0.84, Math.max(0, ordinal - state.lastSweep));
    }

    private static Assessment assessment(int index, RadarPoint point, State state, long timeUs, long ordinal) {
        long dwell = Math.max(0, timeUs - state.firstUs);
        double dwellScore = Math.min(1.0, dwell / (double) PERSISTENCE_US);
        double recurrenceScore = Math.min(1.0, state.observations / (double) MIN_OBSERVATIONS);
        double intensityScore = 0.75;
        if (state.intensityKnown && finitePower(point.powerDb())) {
            double sigma = Math.sqrt(Math.max(1.0, state.intensityVariance));
            double z = Math.abs(point.powerDb() - state.intensityMean) / sigma;
            intensityScore = Math.max(0.0, 1.0 - Math.min(1.0, z / 4.0));
        }
        double probability = clamp(occupancyAt(state, ordinal) * (0.55 * dwellScore + 0.30 * recurrenceScore + 0.15 * intensityScore));
        // Doppler/compensated velocity semantics are not calibrated here; neither field is a hard gate.
        boolean persistent = state.observations >= MIN_OBSERVATIONS && dwell >= PERSISTENCE_US
                && timeUs - state.lastUs <= PERSISTENCE_US;
        String label = persistent && probability >= LABEL_THRESHOLD
                ? "PERSISTENT_BACKGROUND_CANDIDATE" : "FOREGROUND_OR_UNKNOWN";
        return new Assessment(index, probability, label);
    }

    private static boolean valid(RadarPoint point) {
        return point != null && Double.isFinite(point.rangeM()) && point.rangeM() > 0
                && Double.isFinite(point.azimuthDeg());
    }

    private static boolean finitePower(double value) { return Double.isFinite(value); }

    private static Cell cell(RadarPoint point) {
        return new Cell((int) Math.floor(point.rangeM() / RANGE_BIN_M),
                (int) Math.floor((Math.IEEEremainder(point.azimuthDeg(), 360.0) + 180.0) % 360.0 / AZIMUTH_BIN_DEG));
    }

    private static double clamp(double value) { return Math.max(0.0, Math.min(1.0, value)); }
}
