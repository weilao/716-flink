package cn.ship716.nav.contract;

import java.io.Serializable;

/** Background image displacement between consecutive frames, measured in source pixels. */
public record CameraMotionEstimate(double dxPx, double dyPx, double confidence,
                                   double inlierFraction, double residualPx,
                                   int imageWidth, int imageHeight,
                                   int previousFrameIndex) implements Serializable {
    public CameraMotionEstimate {
        confidence = clamp(confidence);
        inlierFraction = clamp(inlierFraction);
        if (!Double.isFinite(dxPx)) dxPx = 0;
        if (!Double.isFinite(dyPx)) dyPx = 0;
        if (!Double.isFinite(residualPx) || residualPx < 0) residualPx = Double.POSITIVE_INFINITY;
        imageWidth = Math.max(0, imageWidth);
        imageHeight = Math.max(0, imageHeight);
    }

    public boolean usable() {
        return confidence > 0 && imageWidth > 0 && imageHeight > 0;
    }

    private static double clamp(double value) {
        if (!Double.isFinite(value)) return 0;
        return Math.max(0, Math.min(1, value));
    }
}
