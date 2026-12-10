package cn.ship716.nav.replay;

public record ClipBoundaryEvent(String scenarioId, String runId, String clipId,
                                long eventTimeUs, long emittedAtUs, Phase phase) implements java.io.Serializable {
    public enum Phase { START, END }
}
