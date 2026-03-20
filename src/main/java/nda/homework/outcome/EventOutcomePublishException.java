package nda.homework.outcome;

/**
 * Raised when an accepted outcome cannot be published to Kafka.
 */
public class EventOutcomePublishException extends RuntimeException {
    public EventOutcomePublishException(String message, Throwable cause) {
        super(message, cause);
    }
}
