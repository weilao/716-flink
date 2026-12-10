package cn.ship716.nav.agent;

import cn.ship716.nav.contract.RevisionReceipt;
import cn.ship716.nav.fusion.RevisionTransport;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;

/** JVM-local, nonblocking revision inbox partitioned by scenario and run. */
public final class LocalRevisionTransport implements RevisionTransport {
    private static final long serialVersionUID = 1L;
    private final ConcurrentHashMap<String, ConcurrentLinkedQueue<Submission>> inboxes = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, ConcurrentLinkedQueue<RevisionReceipt>> receipts = new ConcurrentHashMap<>();

    @Override
    public boolean offerRevision(Submission submission) {
        if (submission == null || submission.command() == null) return false;
        var command = submission.command();
        inboxes.computeIfAbsent(key(command.scenarioId(), command.runId()), ignored -> new ConcurrentLinkedQueue<>())
                .offer(submission);
        return true;
    }

    @Override
    public Submission pollRevision(String scenarioId, String runId) {
        var queue = inboxes.get(key(scenarioId, runId));
        return queue == null ? null : queue.poll();
    }

    public void offerReceipt(RevisionReceipt receipt) {
        receipts.computeIfAbsent(key(receipt.scenarioId(), receipt.runId()), ignored -> new ConcurrentLinkedQueue<>())
                .offer(receipt);
    }

    public RevisionReceipt pollReceipt(String scenarioId, String runId) {
        var queue = receipts.get(key(scenarioId, runId));
        return queue == null ? null : queue.poll();
    }

    private static String key(String scenarioId, String runId) {
        return String.valueOf(scenarioId) + "|" + String.valueOf(runId);
    }
}
