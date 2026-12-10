package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.RevisionCommand;
import java.io.Serializable;

/** Nonblocking transport contract for the authority inbox (Kafka topic: nav.revision.v1). */
public interface RevisionTransport extends Serializable {
    record Submission(String reviewId, RevisionCommand command, String observation) implements Serializable {}

    boolean offerRevision(Submission submission);
    Submission pollRevision(String scenarioId, String runId);
}
