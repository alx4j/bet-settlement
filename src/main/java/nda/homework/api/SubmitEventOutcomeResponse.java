package nda.homework.api;

/**
 * HTTP response for an accepted outcome submission.
 *
 * @param status  outcome submission status
 * @param eventId accepted event identifier
 */
public record SubmitEventOutcomeResponse(
        String status,
        String eventId
) {
}
