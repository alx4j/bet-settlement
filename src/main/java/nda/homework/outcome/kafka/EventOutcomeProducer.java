package nda.homework.outcome.kafka;

import nda.homework.outcome.EventOutcome;

import java.util.concurrent.CompletableFuture;

/**
 * Transport boundary for publishing event outcomes.
 */
public interface EventOutcomeProducer {
    String SUBMISSION_ID_HEADER = "submissionId";

    /**
     * Publishes the supplied outcome to the configured transport.
     *
     * @param eventOutcome  outcome payload to publish
     * @param submissionId  submission key used for status tracking
     * @return send future to support callback handling for non-blocking send outcomes
     */
    CompletableFuture<Void> publish(EventOutcome eventOutcome, String submissionId);
}
