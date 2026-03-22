package nda.homework.outcome.submission;

import nda.homework.outcome.EventOutcome;
import nda.homework.outcome.kafka.EventOutcomeProducer;
import nda.homework.outcome.kafka.EventOutcomePublishException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;

import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Executor;

/**
 * Application service for accepted outcome submissions.
 */
@Service
public class EventOutcomeSubmissionService {
    private static final Logger log = LoggerFactory.getLogger(EventOutcomeSubmissionService.class);

    private final EventOutcomeProducer eventOutcomeProducer;
    private final EventOutcomeSubmissionRepository eventOutcomeSubmissionRepository;
    private final Executor submissionStatusExecutor;

    public EventOutcomeSubmissionService(EventOutcomeProducer eventOutcomeProducer,
                                         EventOutcomeSubmissionRepository eventOutcomeSubmissionRepository,
                                         @Qualifier("submissionStatusExecutor") Executor submissionStatusExecutor) {
        this.eventOutcomeProducer = eventOutcomeProducer;
        this.eventOutcomeSubmissionRepository = eventOutcomeSubmissionRepository;
        this.submissionStatusExecutor = submissionStatusExecutor;
    }

    /**
     * Publishes an accepted event outcome to the asynchronous ingestion flow.
     */
    public EventOutcomeSubmission publish(EventOutcome eventOutcome) {
        EventOutcomeSubmission submission = eventOutcomeSubmissionRepository.save(new EventOutcomeSubmission(
                UUID.randomUUID().toString(),
                eventOutcome.eventId(),
                EventOutcomeSubmissionStatus.PENDING
        ));
        try {
            eventOutcomeProducer.publish(eventOutcome, submission.submissionId())
                    .whenCompleteAsync((ignoredResult, failure) -> {
                        if (failure == null) {
                            return;
                        }
                        handleAsyncPublishFailure(submission.submissionId(), eventOutcome.eventId(), failure);
                    }, submissionStatusExecutor);
            return submission;
        } catch (EventOutcomePublishException exception) {
            markSubmissionFailed(submission.submissionId(), eventOutcome.eventId(),
                    "Failed to publish outcome submission before async path.", exception);
            throw exception;
        } catch (RuntimeException exception) {
            markSubmissionFailed(submission.submissionId(), eventOutcome.eventId(),
                    "Failed to publish outcome submission before async path.", exception);
            throw new EventOutcomePublishException("Failed to publish event outcome", exception);
        }
    }

    /**
     * Returns a submission by id for status querying.
     */
    public EventOutcomeSubmission getSubmission(String submissionId) {
        return findSubmission(submissionId)
                .orElseThrow(() -> new EventOutcomeSubmissionNotFoundException(submissionId));
    }

    /**
     * Marks submission status as PROCESSED after successful handoff to settlement.
     */
    public void markProcessed(String submissionId) {
        setStatusOrWarn(submissionId, EventOutcomeSubmissionStatus.PROCESSED);
    }

    /**
     * Marks submission status as FAILED for publish/consumer path failures.
     */
    public void markFailed(String submissionId) {
        setStatusOrWarn(submissionId, EventOutcomeSubmissionStatus.FAILED);
    }

    private Optional<EventOutcomeSubmission> findSubmission(String submissionId) {
        return eventOutcomeSubmissionRepository.findById(submissionId);
    }

    private void setStatusOrWarn(String submissionId, EventOutcomeSubmissionStatus status) {
        boolean updated = eventOutcomeSubmissionRepository.updateStatus(submissionId, status);
        if (!updated) {
            log.debug("Submission status transition was skipped for submissionId={}", submissionId);
        }
    }

    private void markSubmissionFailed(String submissionId, String eventId, String message, Throwable exception) {
        boolean statusUpdated = eventOutcomeSubmissionRepository.updateStatus(
                submissionId,
                EventOutcomeSubmissionStatus.FAILED
        );
        log.error("{} submissionId={}, eventId={}", message, submissionId, eventId, exception);
        if (!statusUpdated) {
            log.debug("Submission status was not updated after async publish failure. submissionId={}, eventId={}", submissionId, eventId);
        }
    }

    private void handleAsyncPublishFailure(String submissionId, String eventId, Throwable failure) {
        try {
            markSubmissionFailed(submissionId, eventId, "Failed to publish event outcome asynchronously.", failure);
        } catch (RuntimeException statusException) {
            statusException.addSuppressed(failure);
            log.error("Failed to persist FAILED submission status after async publish failure. submissionId={}, eventId={}",
                    submissionId, eventId, statusException);
        }
    }
}
