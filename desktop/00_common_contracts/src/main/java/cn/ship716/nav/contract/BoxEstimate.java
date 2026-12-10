package cn.ship716.nav.contract;

import java.io.Serializable;

/** A measured image box or a prediction with an explicit expiry and uncertainty. */
public record BoxEstimate(DetectionBox box, long measurementTimeUs, long validUntilUs,
                          Double covarianceX, Double covarianceY, boolean measured) implements Serializable {
    public boolean validAt(long timeUs) { return timeUs <= validUntilUs; }
}
