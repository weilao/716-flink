package cn.ship716.nav.fusion;



import cn.ship716.nav.contract.DetectionBox;

import cn.ship716.nav.contract.FusionConfig;

import java.io.Serializable;



public final class ConstantVelocityKalmanFilter implements Serializable {

    private final Axis x, y;

    private Axis radial;

    private final double q, r;

    private final double maxImageSpeedPxPerSecond;

    private double width, height;

    private long timeUs;

    private long latestRangeTime = Long.MIN_VALUE;

    private long lastInputRangeTime = Long.MIN_VALUE;

    private Double pendingRange;

    private long pendingRangeTime;

    // Image acceleration variance is in px?/s?; it must not drive the metre-domain filter.

    private static final double RADIAL_Q = 5.0, RADIAL_R = 0.64, RATE_R = 4.0;

    static final double MAX_RADIAL_SPEED = 15.0;





    public ConstantVelocityKalmanFilter(DetectionBox box, long timeUs, FusionConfig config) {

        q = config.kalmanQ;

        r = config.kalmanR;

        maxImageSpeedPxPerSecond = config.maxImageSpeedPxPerSecond;

        x = new Axis((box.x1() + box.x2()) / 2, 0, r);

        y = new Axis((box.y1() + box.y2()) / 2, 0, r);

        width = box.x2() - box.x1();

        height = box.y2() - box.y1();

        this.timeUs = timeUs;

    }



    public void predict(long targetUs) {

        predict(targetUs, 0, 0, 1, 1);

    }

    public void predict(long targetUs, double egoDx, double egoDy, double egoConfidence,
                        double velocityDamping) {

        if (targetUs < timeUs) throw new IllegalArgumentException("Kalman timestamps must be monotonic");

        double dt = (targetUs - timeUs) / 1_000_000.0;

        double damping = Math.max(0, Math.min(1, velocityDamping));
        x.velocity *= damping;
        y.velocity *= damping;
        x.predict(dt, q);

        y.predict(dt, q);

        x.position += finite(egoDx);
        y.position += finite(egoDy);

        double confidence = Math.max(0, Math.min(1, finite(egoConfidence)));
        double egoVariance = (1 - confidence) * Math.max(16, 900 * Math.min(1, dt / 0.04));
        x.p00 += egoVariance;
        y.p00 += egoVariance;

        timeUs = targetUs;

    }



    public void observeBox(DetectionBox box) {

        observeBox(box, 1.0);

    }

    public void observeBox(DetectionBox box, double measurementWeight) {

        double confidence = Math.max(0.01, Math.min(1, box.confidence()));

        double weight = Math.max(0.05, Math.min(1, measurementWeight));

        double observationNoise = r / (confidence * weight);

        x.observe((box.x1() + box.x2()) / 2, observationNoise, false);

        y.observe((box.y1() + box.y2()) / 2, observationNoise, false);

        double sizeWeight = 0.5 * confidence * weight;

        width += sizeWeight * ((box.x2() - box.x1()) - width);

        height += sizeWeight * ((box.y2() - box.y1()) - height);

        constrainImageVelocity();

    }

    public void blendImageVelocity(double velocityX, double velocityY, double weight) {
        if (!Double.isFinite(velocityX) || !Double.isFinite(velocityY)) return;
        double alpha = Math.max(0, Math.min(1, weight));
        x.velocity += alpha * (velocityX - x.velocity);
        y.velocity += alpha * (velocityY - y.velocity);
        constrainImageVelocity();
    }

    private void constrainImageVelocity() {
        double speed = Math.hypot(x.velocity, y.velocity);
        if (speed <= maxImageSpeedPxPerSecond || speed == 0) return;
        double scale = maxImageSpeedPxPerSecond / speed;
        x.velocity *= scale;
        y.velocity *= scale;
    }

    private static double finite(double value) { return Double.isFinite(value) ? value : 0; }



    public void observeRadial(long sweepTimeUs, double rangeM, Double rangeRate) {
        observeRadial(sweepTimeUs, rangeM, rangeRate, RADIAL_R);
    }

    public void observeRadial(long sweepTimeUs, double rangeM, Double rangeRate, double measurementVariance) {

        if (sweepTimeUs <= lastInputRangeTime) return;

        lastInputRangeTime = sweepTimeUs;

        double interval = radial == null ? 0 : (sweepTimeUs - latestRangeTime) / 1_000_000.0;

        Double rate = rangeRate != null && Math.abs(rangeRate) <= MAX_RADIAL_SPEED ? rangeRate : null;

        boolean reset = radial == null;

        if (!reset) {

            double expected = radial.position + radial.velocity * interval;

            if (Math.abs(rangeM - expected) > 2.0 + MAX_RADIAL_SPEED * Math.min(interval, 0.20)) {

                double elapsed = (sweepTimeUs - pendingRangeTime) / 1_000_000.0;

                if (pendingRange == null || elapsed > 0.35

                        || Math.abs(rangeM - pendingRange) > 1.0 + MAX_RADIAL_SPEED * elapsed) {

                    pendingRange = rangeM;

                    pendingRangeTime = sweepTimeUs;

                    return;

                }

                reset = true; // Two independent sweeps establish a new range surface.

            }

        }

        pendingRange = null;

        if (reset) {

            radial = new Axis(rangeM, rate == null ? 0 : rate, measurementVariance);

            radial.p11 = RATE_R;

        } else {

            radial.predict(interval, RADIAL_Q);

            radial.observe(rangeM, measurementVariance, false);

            if (rate != null) radial.observe(rate, RATE_R, true);

            radial.velocity = Math.max(-MAX_RADIAL_SPEED, Math.min(MAX_RADIAL_SPEED, radial.velocity));

        }

        latestRangeTime = sweepTimeUs;

    }



    public double covarianceX() { return x.p00; }

    public double covarianceY() { return y.p00; }

    public double positionVelocityCovarianceX() { return x.p01; }

    public double positionVelocityCovarianceY() { return y.p01; }

    public double velocityVarianceX() { return x.p11; }

    public double velocityVarianceY() { return y.p11; }

    public double centerX() { return x.position; }

    public double centerY() { return y.position; }

    public double velocityX() { return x.velocity; }

    public double velocityY() { return y.velocity; }

    public double width() { return width; }

    public double height() { return height; }

    long timeUs() { return timeUs; }

    public Double radialVelocity() { return radial == null ? null : radial.velocity; }

    /** Forecast covariance in the same radial horizon used by rangeM(). */
    public Double rangeVarianceM2() { return rangeVarianceAt(timeUs); }

    public Double rangeVarianceAt(long predictionUs) {
        if (radial == null) return null;
        double dt = Math.max(0, (predictionUs - latestRangeTime) / 1_000_000.0);
        return radial.p00 + 2 * dt * radial.p01 + dt * dt * radial.p11 + RADIAL_Q * dt * dt * dt / 3;
    }

    public Double rangeAt(long predictionUs) {
        if (radial == null) return null;
        double dt = Math.max(0, (predictionUs - latestRangeTime) / 1_000_000.0);
        return Math.max(0, radial.position + radial.velocity * dt);
    }

    public Double rangeM() {

        return radial == null ? null : Math.max(0, radial.position + radial.velocity * Math.min(0.20, (timeUs - latestRangeTime) / 1_000_000.0));

    }



    // The 4x4 image covariance is block diagonal for (cx,vx) and (cy,vy).

    // Q is the integrated continuous white-acceleration model, q * [dt^3/3, dt^2/2; dt^2/2, dt].

    private static final class Axis implements Serializable {

        private double position, velocity, p00, p01, p11;



        Axis(double position, double velocity, double r) {

            this.position = position;

            this.velocity = velocity;

            p00 = r;

            p11 = 100 * r;

        }



        void predict(double dt, double q) {

            position += dt * velocity;

            p00 += 2 * dt * p01 + dt * dt * p11 + q * dt * dt * dt / 3;

            p01 += dt * p11 + q * dt * dt / 2;

            p11 += q * dt;

        }



        void observe(double value, double r, boolean measureVelocity) {

            double innovation = value - (measureVelocity ? velocity : position);

            double crossPosition = measureVelocity ? p01 : p00;

            double crossVelocity = measureVelocity ? p11 : p01;

            double s = (measureVelocity ? p11 : p00) + r;

            double k0 = crossPosition / s, k1 = crossVelocity / s;

            position += k0 * innovation;

            velocity += k1 * innovation;

            p00 = Math.max(0, p00 - k0 * crossPosition);

            p01 -= k0 * crossVelocity;

            p11 = Math.max(0, p11 - k1 * crossVelocity);

        }

    }

}


