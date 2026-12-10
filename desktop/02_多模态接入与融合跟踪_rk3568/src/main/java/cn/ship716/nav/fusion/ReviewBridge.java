package cn.ship716.nav.fusion;

/** Transport hooks for bounded, same-JVM Stage 2 replay. Payloads are serialized at stream boundaries. */
public interface ReviewBridge extends RevisionTransport {
    String TICK = "__navigation_tick__";
    String ACK_PROBE = "__navigation_ack_probe__:";
    boolean admit(String scenario, String run, String attemptId);
    default boolean admit(ReviewInput input) {
        var anomaly = input.anomaly();
        return admit(anomaly.scenarioId(), anomaly.runId(), input.attemptId());
    }
    default void observeTime(String scenario, String run, long eventTimeUs) {}
    void complete(String scenario, String run, String attemptId);
    boolean hasOutstanding(String scenario, String run);
    String pollReviewResult(String scenario, String run);
    default java.util.List<cn.ship716.nav.contract.RevisionReceipt> loadCommittedReceipts() throws Exception { return java.util.List.of(); }

    default boolean reviewsEnabled() { return true; }
    default void replayEventProcessed() {}
    default java.util.Set<String> outstandingSnapshot() { return java.util.Set.of(); }
    default void restoreOutstanding(java.util.Set<String> attempts) {}
    default void confirmFinished(String scenario, String run, String clip, String probe) {}
    void clipFinished(String scenario, String run, String clip);
}




