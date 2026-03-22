package nda.homework.outcome.kafka;

import nda.homework.outcome.EventOutcome;
import nda.homework.outcome.submission.EventOutcomeSubmissionService;
import nda.homework.outcome.submission.MissingSubmissionIdHeaderException;
import nda.homework.settlement.BetSettlementOrchestrator;
import java.nio.charset.StandardCharsets;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

/**
 * Kafka consumer for accepted event outcomes.
 */
@Component
public class KafkaEventOutcomeConsumer {
    private static final Logger log = LoggerFactory.getLogger(KafkaEventOutcomeConsumer.class);

    private final BetSettlementOrchestrator betSettlementOrchestrator;
    private final EventOutcomeSubmissionService eventOutcomeSubmissionService;

    public KafkaEventOutcomeConsumer(BetSettlementOrchestrator betSettlementOrchestrator,
                                     EventOutcomeSubmissionService eventOutcomeSubmissionService) {
        this.betSettlementOrchestrator = betSettlementOrchestrator;
        this.eventOutcomeSubmissionService = eventOutcomeSubmissionService;
    }

    /**
     * Consumes one event outcome and delegates bet matching and settlement-request creation.
     */
    @KafkaListener(
            topics = "${bet-settlement.topics.event-outcomes}",
            groupId = "${bet-settlement.kafka.groups.event-outcomes:bet-settlement-event-outcomes}",
            concurrency = "${bet-settlement.kafka.listener.concurrency:4}"
    )
    public void onEventOutcome(EventOutcome eventOutcome,
                               @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
                               @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                               @Header(KafkaHeaders.OFFSET) long offset,
                               @Header(name = EventOutcomeProducer.SUBMISSION_ID_HEADER, required = false) byte[] submissionIdBytes) {
        log.info("Consumed event outcome from Kafka. topic={}, partition={}, offset={}, eventId={}, eventName={}",
                topic, partition, offset, eventOutcome.eventId(), eventOutcome.eventName());
        String submissionId = requireSubmissionId(submissionIdBytes, topic, partition, offset, eventOutcome.eventId());
        try {
            betSettlementOrchestrator.process(eventOutcome);
            eventOutcomeSubmissionService.markProcessed(submissionId);
        } catch (RuntimeException exception) {
            eventOutcomeSubmissionService.markFailed(submissionId);
            throw exception;
        }
    }

    private String requireSubmissionId(byte[] submissionIdBytes, String topic, int partition, long offset, String eventId) {
        if (submissionIdBytes == null || submissionIdBytes.length == 0) {
            log.error("Rejecting event outcome without submissionId header. topic={}, partition={}, offset={}, eventId={}",
                    topic, partition, offset, eventId);
            throw new MissingSubmissionIdHeaderException("Missing submissionId header for event outcome");
        }
        String submissionId = new String(submissionIdBytes, StandardCharsets.UTF_8);
        if (submissionId.isBlank()) {
            log.error("Rejecting event outcome with blank submissionId header. topic={}, partition={}, offset={}, eventId={}",
                    topic, partition, offset, eventId);
            throw new MissingSubmissionIdHeaderException("Blank submissionId header for event outcome");
        }
        return submissionId;
    }
}
