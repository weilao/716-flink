package cn.ship716.nav.contract;

public record DetectionBox(double x1, double y1, double x2, double y2, double confidence, int classId, String className) implements java.io.Serializable {}

