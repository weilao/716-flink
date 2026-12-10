package cn.ship716.nav.contract;

import java.util.List;

public record RadarSweepEvent(String scenarioId, String runId, String clipId, long eventTimeUs, long emittedAtUs, List<RadarPoint> points) implements java.io.Serializable { public RadarSweepEvent { points = List.copyOf(points); } }

