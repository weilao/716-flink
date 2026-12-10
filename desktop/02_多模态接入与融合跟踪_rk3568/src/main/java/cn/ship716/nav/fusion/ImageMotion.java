package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.DetectionBox;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.List;

/** Motion measured over separated image samples, with a separate observation model for clipping. */
final class ImageMotion {
    record Sample(long time, DetectionBox box, double egoOffsetX, double egoOffsetY) implements Serializable {
        Sample(long time, DetectionBox box) { this(time, box, 0, 0); }
    }
    record Velocity(double x, double y, double confidence) {}
    private record Fit(double origin, double velocity, double noise, double spread, double mean) {
        double at(double t) { return origin + velocity * t; }
        double variance(double t) { return noise * (1 + (t - mean) * (t - mean) / spread); }
        double velocityVariance() { return noise / spread; }
    }

    private ImageMotion() {}

    static double[] egoOffsetAt(Deque<Sample> history, long time) {
        if (history == null) return new double[]{0, 0};
        Sample latest = null;
        for (Sample sample : history) {
            if (sample.time() > time) break;
            latest = sample;
        }
        return latest == null ? new double[]{0, 0}
                : new double[]{latest.egoOffsetX(), latest.egoOffsetY()};
    }

    static boolean shortContinuation(Deque<Sample> history, DetectionBox next, long now) {
        if (history == null || history.size() < 4) return false;
        var last = history.getLast();
        var samples = separated(history, last.time() - 240_000, last.time());
        if (samples.size() < 3 || !similarSize(last.box(), next, .38)) return false;
        return compatible(samples, last, next, now, 4.0);
    }

    static Velocity robustVelocity(Deque<Sample> history, long now, int frameWidth, int frameHeight,
                                   double maxSpeedPxPerSecond) {
        if (history == null || history.size() < 3) return null;
        var samples = new ArrayList<Sample>();
        for (Sample sample : history) {
            if (now - sample.time() > 650_000 || sample.time() > now) continue;
            DetectionBox box = sample.box();
            if (box.confidence() < .25 || width(box) < 5 || height(box) < 4) continue;
            samples.add(sample);
        }
        if (samples.size() < 3) return null;

        var xSlopes = new ArrayList<double[]>();
        var ySlopes = new ArrayList<double[]>();
        for (int i = 0; i < samples.size(); i++) {
            for (int j = i + 1; j < samples.size(); j++) {
                Sample first = samples.get(i), second = samples.get(j);
                double dt = (second.time() - first.time()) / 1_000_000.0;
                if (dt < .08 || dt > .65) continue;
                double firstWeight = sampleWeight(first, frameWidth, frameHeight);
                double secondWeight = sampleWeight(second, frameWidth, frameHeight);
                double weight = firstWeight * secondWeight;
                if (weight < .08) continue;
                double vx = (x(second.box()) - second.egoOffsetX() - x(first.box()) + first.egoOffsetX()) / dt;
                double vy = (y(second.box()) - second.egoOffsetY() - y(first.box()) + first.egoOffsetY()) / dt;
                xSlopes.add(new double[]{vx, weight});
                ySlopes.add(new double[]{vy, weight});
            }
        }
        if (xSlopes.size() < 2) return null;
        double vx = weightedMedian(xSlopes), vy = weightedMedian(ySlopes);
        double speed = Math.hypot(vx, vy);
        if (!Double.isFinite(speed)) return null;
        if (speed > maxSpeedPxPerSecond && speed > 0) {
            double scale = maxSpeedPxPerSecond / speed;
            vx *= scale;
            vy *= scale;
        }
        double confidence = Math.min(1, .35 + .10 * xSlopes.size())
                * samples.stream().mapToDouble(sample -> sampleWeight(sample, frameWidth, frameHeight)).average().orElse(0);
        return confidence < .25 ? null : new Velocity(vx, vy, confidence);
    }

    static double measurementWeight(DetectionBox box, int frameWidth, int frameHeight) {
        return sampleWeight(new Sample(0, box), frameWidth, frameHeight);
    }

    private static double weightedMedian(List<double[]> values) {
        values.sort(Comparator.comparingDouble(value -> value[0]));
        double total = values.stream().mapToDouble(value -> value[1]).sum();
        double cumulative = 0;
        for (double[] value : values) {
            cumulative += value[1];
            if (cumulative >= total / 2) return value[0];
        }
        return values.get(values.size() - 1)[0];
    }

    private static double sampleWeight(Sample sample, int frameWidth, int frameHeight) {
        DetectionBox box = sample.box();
        double weight = Math.max(.05, Math.min(1, box.confidence()));
        double horizontalMargin = Math.max(2, frameWidth * .025);
        double verticalMargin = Math.max(2, frameHeight * .025);
        boolean edge = box.x1() <= horizontalMargin || box.y1() <= verticalMargin
                || frameWidth > 0 && box.x2() >= frameWidth - horizontalMargin
                || frameHeight > 0 && box.y2() >= frameHeight - verticalMargin;
        double clipped = edge ? .20 : 1.0;
        if (frameWidth > 0 && box.x1() <= 0 || frameHeight > 0 && box.y1() <= 0
                || frameWidth > 0 && box.x2() >= frameWidth || frameHeight > 0 && box.y2() >= frameHeight)
            clipped = .10;
        return weight * clipped;
    }

    static boolean bridge(Deque<Sample> before, Deque<Sample> after, DetectionBox birth, long born) {
        if (before == null || after == null || before.size() < 4 || after.size() < 4) return false;
        Sample exit = before.getLast();
        if (after.getFirst().time() != born || born <= exit.time()) return false;
        var departure = separated(before, exit.time() - 290_000, exit.time());
        var arrival = separated(after, born, born + 300_000);
        if (departure.size() < 3 || arrival.size() < 3) return false;
        if (clippedReturn(before, after, birth)) return true;
        if (!similarSize(exit.box(), birth, .45) || !compatible(departure, exit, birth, born, 5.99)) return false;
        Fit ax = fit(departure, exit.time(), true), ay = fit(departure, exit.time(), false);
        Fit bx = fit(arrival, born, true), by = fit(arrival, born, false);
        double av = Math.hypot(ax.velocity, ay.velocity), bv = Math.hypot(bx.velocity, by.velocity);
        if (Math.min(av, bv) < 20) return false;
        if ((ax.velocity * bx.velocity + ay.velocity * by.velocity) < .65 * av * bv)
            return false;
        double vx = ax.velocity - bx.velocity, vy = ay.velocity - by.velocity;
        double velocityNis = vx * vx / (ax.velocityVariance() + bx.velocityVariance() + 3600)
                + vy * vy / (ay.velocityVariance() + by.velocityVariance() + 3600);
        return velocityNis <= 5.99 && compatible(arrival, new Sample(born, birth), exit.box(), exit.time(), 5.99);
    }

    static boolean irregularCadence(DetectionBox last, DetectionBox previous, DetectionBox next, double overlap) {
        if (overlap < .43 || !similarSize(last, next, .43) || !similarSize(previous, last, .43)) return false;
        if (overlap >= .65) return true;
        double dx = x(next) - x(last), dy = y(next) - y(last);
        double px = x(last) - x(previous), py = y(last) - y(previous);
        return px * dx + py * dy > .50 * Math.hypot(px, py) * Math.hypot(dx, dy);
    }

    static boolean edgeResize(DetectionBox previous, DetectionBox next) {
        return sharedEdge(previous, next) && verticalOverlap(previous, next) >= .32
                && Math.min(height(previous), height(next)) >= .32 * Math.max(height(previous), height(next))
                && Math.min(width(previous), width(next)) >= .20 * Math.max(width(previous), width(next));
    }

    static boolean shortEdgeReturn(Deque<Sample> before, DetectionBox entry) {
        return before != null && clippedDeparture(before, entry, 1.25);
    }

    private static boolean clippedReturn(Deque<Sample> before, Deque<Sample> after, DetectionBox birth) {
        if (!clippedDeparture(before, birth, 1.45)) return false;
        var measured = after.iterator();
        measured.next();
        DetectionBox second = measured.next().box(), third = measured.next().box();
        boolean left = birth.x1() <= 2;
        return sameEdge(birth, second, left) && sameEdge(birth, third, left)
                && width(second) > width(birth) * 1.15 && width(third) > width(second);
    }

    private static boolean clippedDeparture(Deque<Sample> before, DetectionBox entry, double verticalLimit) {
        if (before.size() < 3) return false;
        var measured = before.descendingIterator();
        DetectionBox exit = measured.next().box(), prior = measured.next().box(), earlier = measured.next().box();
        boolean left = Math.max(exit.x1(), entry.x1()) <= 2;
        if (!sameEdge(exit, entry, left) || !sameEdge(exit, prior, left) || !sameEdge(exit, earlier, left)
                || width(earlier) <= width(prior) || width(prior) <= width(exit) * 1.15) return false;
        double height = Math.max(height(exit), height(entry));
        return Math.min(height(exit), height(entry)) >= .55 * height
                && Math.abs(y(exit) - y(entry)) <= verticalLimit * height
                && Math.max(width(exit), width(entry)) <= 2.2 * Math.min(width(exit), width(entry));
    }

    private static boolean sharedEdge(DetectionBox a, DetectionBox b) {
        return Math.max(a.x1(), b.x1()) <= 2 || sameEdge(a, b, false);
    }

    private static boolean sameEdge(DetectionBox a, DetectionBox b, boolean left) {
        return left ? Math.max(a.x1(), b.x1()) <= 2 : Math.abs(a.x2() - b.x2()) <= 2;
    }

    private static double verticalOverlap(DetectionBox a, DetectionBox b) {
        return Math.max(0, Math.min(a.y2(), b.y2()) - Math.max(a.y1(), b.y1())) / Math.min(height(a), height(b));
    }

    private static boolean similarSize(DetectionBox a, DetectionBox b, double tolerance) {
        return Math.abs(Math.log(width(a) / width(b))) + Math.abs(Math.log(height(a) / height(b))) <= tolerance;
    }

    private static List<Sample> separated(Deque<Sample> history, long start, long end) {
        var result = new ArrayList<Sample>();
        for (var item : history) if (item.time() >= start && item.time() <= end
                && (result.isEmpty() || item.time() - result.get(result.size() - 1).time() >= 60_000)) result.add(item);
        return result;
    }

    private static boolean compatible(List<Sample> samples, Sample anchor, DetectionBox target, long time, double limit) {
        Fit fx = fit(samples, anchor.time(), true), fy = fit(samples, anchor.time(), false);
        double dt = (time - anchor.time()) / 1_000_000.0;
        double dx = x(target) - fx.at(dt), dy = y(target) - fy.at(dt);
        double maxX = Math.max(8, width(anchor.box()) * .55), maxY = Math.max(5, height(anchor.box()) * .55);
        return Math.abs(dx) <= maxX && Math.abs(dy) <= maxY
                && dx * dx / Math.min(maxX * maxX, fx.variance(dt))
                + dy * dy / Math.min(maxY * maxY, fy.variance(dt)) <= limit;
    }

    private static Fit fit(List<Sample> samples, long origin, boolean horizontal) {
        double mean = 0, center = 0;
        for (var item : samples) {
            mean += (item.time() - origin) / 1_000_000.0;
            center += horizontal ? x(item.box()) : y(item.box());
        }
        mean /= samples.size();
        center /= samples.size();
        double spread = 0, covariance = 0;
        for (var item : samples) {
            double dt = (item.time() - origin) / 1_000_000.0 - mean;
            spread += dt * dt;
            covariance += dt * ((horizontal ? x(item.box()) : y(item.box())) - center);
        }
        double velocity = covariance / spread, offset = center - velocity * mean, residual = 0;
        for (var item : samples) {
            double d = (horizontal ? x(item.box()) : y(item.box())) - offset
                    - velocity * (item.time() - origin) / 1_000_000.0;
            residual += d * d;
        }
        return new Fit(offset, velocity, 9 + residual / (samples.size() - 2), spread, mean);
    }

    private static double x(DetectionBox b) { return (b.x1() + b.x2()) / 2; }
    private static double y(DetectionBox b) { return (b.y1() + b.y2()) / 2; }
    private static double width(DetectionBox b) { return b.x2() - b.x1(); }
    private static double height(DetectionBox b) { return b.y2() - b.y1(); }
}
