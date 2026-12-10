package cn.ship716.nav.contract;

public record RadarPoint(long eventTimeUs, double rangeM, double dopplerMps, double compVelocityMps, double azimuthDeg, double elevationDeg, double powerDb, double x, double y, double z, double u, double v, boolean inImageFov) implements java.io.Serializable {}

