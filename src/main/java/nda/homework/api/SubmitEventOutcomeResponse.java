package nda.homework.api;

import nda.homework.outcome.submission.EventOutcomeSubmissionStatus;

/**
 * HTTP response for one outcome submission acceptance or status lookup.
 *
 * @param status  current outcome submission status
 * @param eventId submitted event identifier
 * @param submissionId server-generated submission identifier
 */
public record SubmitEventOutcomeResponse(
        EventOutcomeSubmissionStatus status,
        String eventId,
        String submissionId
) {
}
