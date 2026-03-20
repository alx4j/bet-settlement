package nda.homework.outcome;

import org.springframework.stereotype.Service;

/**
 * Application service for accepted outcome submissions.
 */
@Service
public class EventOutcomeSubmissionService {
    private final EventOutcomeProducer eventOutcomeProducer;

    public EventOutcomeSubmissionService(EventOutcomeProducer eventOutcomeProducer) {
        this.eventOutcomeProducer = eventOutcomeProducer;
    }

    /**
     * Publishes an accepted event outcome to the asynchronous ingestion flow.
     */
    public void publish(EventOutcome eventOutcome) {
        eventOutcomeProducer.publish(eventOutcome);
    }
}
