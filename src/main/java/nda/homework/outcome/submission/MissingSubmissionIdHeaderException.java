package nda.homework.outcome.submission;

/**
 * Raised when an event-outcome Kafka record does not carry the required submission id header.
 */
public class MissingSubmissionIdHeaderException extends RuntimeException {
    public MissingSubmissionIdHeaderException(String message) {
        super(message);
    }
}
