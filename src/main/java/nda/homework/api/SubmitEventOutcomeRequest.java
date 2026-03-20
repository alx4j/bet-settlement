package nda.homework.api;

import jakarta.validation.constraints.NotBlank;

/**
 * HTTP request for a completed sports event outcome.
 *
 * @param eventId       unique event identifier
 * @param eventName     event display name
 * @param eventWinnerId winning participant identifier
 */
public record SubmitEventOutcomeRequest(
        @NotBlank(message = "event id is required") String eventId,
        @NotBlank(message = "event name is required") String eventName,
        @NotBlank(message = "event winner id is required") String eventWinnerId
) {
}
