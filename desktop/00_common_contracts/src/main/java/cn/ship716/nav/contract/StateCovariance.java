package cn.ship716.nav.contract;

import java.io.Serializable;

/** Position/velocity covariance in image coordinates; range variance in metres squared. */
public record StateCovariance(double positionX, double positionY, double velocityX, double velocityY,
                              double positionVelocityCovarianceX, double positionVelocityCovarianceY,
                              Double rangeVarianceM2) implements Serializable {}
