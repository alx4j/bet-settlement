package nda.homework.api;

import nda.homework.outcome.EventOutcome;
import nda.homework.outcome.EventOutcomeSubmissionService;
import jakarta.validation.Valid;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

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
    @ResponseStatus(HttpStatus.ACCEPTED)
    public SubmitEventOutcomeResponse submitOutcome(@Valid @RequestBody SubmitEventOutcomeRequest request) {
        EventOutcome eventOutcome = eventOutcomeRequestMapper.toEventOutcome(request);
        eventOutcomeSubmissionService.publish(eventOutcome);
        log.info("Accepted event outcome submission for asynchronous processing. eventId={}, eventName={}",
                request.eventId(), request.eventName());
        return new SubmitEventOutcomeResponse("ACCEPTED", request.eventId());
    }
}
