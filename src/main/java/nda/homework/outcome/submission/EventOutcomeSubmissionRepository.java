package nda.homework.outcome.submission;

import java.util.Optional;

/**
 * Storage contract for event-outcome submissions used to report processing status.
 */
public interface EventOutcomeSubmissionRepository {
    /**
     * Persists a submission record and returns the stored value.
     */
    EventOutcomeSubmission save(EventOutcomeSubmission submission);

    /**
     * Retrieves one submission by its server-generated identifier.
     */
    Optional<EventOutcomeSubmission> findById(String submissionId);

    /**
     * Attempts a status transition for one submission and returns whether a row was changed.
     * Implementations should keep transitions monotonic by preventing status downgrades.
     */
    boolean updateStatus(String submissionId, EventOutcomeSubmissionStatus status);
}
