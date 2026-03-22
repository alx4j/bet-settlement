package nda.homework.api;

import nda.homework.outcome.EventOutcome;
import nda.homework.outcome.submission.EventOutcomeSubmission;
import nda.homework.outcome.submission.EventOutcomeSubmissionService;
import jakarta.validation.Valid;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.servlet.support.ServletUriComponentsBuilder;

import java.net.URI;

/**
 * HTTP entry point for completed sports event outcomes.
 */
@RestController
@RequestMapping("/api/event-outcomes")
public class EventOutcomeApi {
    private static final Logger log = LoggerFactory.getLogger(EventOutcomeApi.class);

    private final EventOutcomeSubmissionService eventOutcomeSubmissionService;
    private final EventOutcomeRequestMapper eventOutcomeRequestMapper;

    public EventOutcomeApi(EventOutcomeSubmissionService eventOutcomeSubmissionService,
                           EventOutcomeRequestMapper eventOutcomeRequestMapper) {
        this.eventOutcomeSubmissionService = eventOutcomeSubmissionService;
        this.eventOutcomeRequestMapper = eventOutcomeRequestMapper;
    }

    /**
     * Accepts a completed event outcome and publishes it to the settlement flow.
     */
    @PostMapping
    public ResponseEntity<SubmitEventOutcomeResponse> submitOutcome(@Valid @RequestBody SubmitEventOutcomeRequest request) {
        EventOutcome eventOutcome = eventOutcomeRequestMapper.toEventOutcome(request);
        var submission = eventOutcomeSubmissionService.publish(eventOutcome);
        log.info("Accepted event outcome submission for asynchronous processing. eventId={}, eventName={}",
                request.eventId(), request.eventName());
        URI location = ServletUriComponentsBuilder.fromCurrentRequest()
                .path("/{submissionId}")
                .buildAndExpand(submission.submissionId())
                .toUri();
        return ResponseEntity.status(HttpStatus.ACCEPTED)
                .location(location)
                .body(mapToResponse(submission));
    }

    /**
     * Returns current status and event id for a previously accepted outcome submission.
     */
    @GetMapping("/{submissionId}")
    public SubmitEventOutcomeResponse getOutcomeStatus(@PathVariable String submissionId) {
        return mapToResponse(eventOutcomeSubmissionService.getSubmission(submissionId));
    }

    private SubmitEventOutcomeResponse mapToResponse(EventOutcomeSubmission submission) {
        return new SubmitEventOutcomeResponse(submission.status(), submission.eventId(), submission.submissionId());
    }
}
