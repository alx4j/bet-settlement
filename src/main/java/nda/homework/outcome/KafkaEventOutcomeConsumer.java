package nda.homework.outcome;

import nda.homework.settlement.BetSettlementOrchestrator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.stereotype.Component;
import org.springframework.messaging.handler.annotation.Header;

/**
 * Kafka consumer for accepted event outcomes.
 */
@Component
public class KafkaEventOutcomeConsumer {
    private static final Logger log = LoggerFactory.getLogger(KafkaEventOutcomeConsumer.class);

    private final BetSettlementOrchestrator betSettlementOrchestrator;

    public KafkaEventOutcomeConsumer(BetSettlementOrchestrator betSettlementOrchestrator) {
        this.betSettlementOrchestrator = betSettlementOrchestrator;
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
                               @Header(KafkaHeaders.OFFSET) long offset) {
        log.info("Consumed event outcome from Kafka. topic={}, partition={}, offset={}, eventId={}, eventName={}",
                topic, partition, offset, eventOutcome.eventId(), eventOutcome.eventName());
        betSettlementOrchestrator.process(eventOutcome);
    }
}
