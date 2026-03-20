package nda.homework.outcome;

/**
 * Canonical event-outcome message shared across the HTTP and Kafka boundaries.
 *
 * @param eventId       unique event identifier
 * @param eventName     event display name
 * @param eventWinnerId winning participant identifier
 */
public record EventOutcome(
        String eventId,
        String eventName,
        String eventWinnerId
) {
}
