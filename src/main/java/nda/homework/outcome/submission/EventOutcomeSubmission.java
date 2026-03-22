package nda.homework.outcome.submission;

/**
 * Canonical submission metadata for async outcome processing.
 *
 * @param submissionId unique submission identifier
 * @param eventId      related event identifier from the payload
 * @param status       current processing status
 */
public record EventOutcomeSubmission(
        String submissionId,
        String eventId,
        EventOutcomeSubmissionStatus status
) {
}

