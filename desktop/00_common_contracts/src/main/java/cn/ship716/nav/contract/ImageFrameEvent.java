package cn.ship716.nav.contract;



import java.io.Serializable;



public record ImageFrameEvent(String scenarioId, String runId, String clipId, long eventTimeUs,

                              long emittedAtUs, String frameRef, int frameIndex) implements Serializable {

    public ImageFrameEvent(String scenarioId, String runId, String clipId, long eventTimeUs,

                           long emittedAtUs, String frameRef) {

        this(scenarioId, runId, clipId, eventTimeUs, emittedAtUs, frameRef, 0);

    }

}

