package nda.homework.outcome;

import nda.homework.config.KafkaTopicsProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletableFuture;

/**
 * Kafka producer for accepted event outcomes.
 */
@Component
public class KafkaEventOutcomeProducer implements EventOutcomeProducer {
    private static final Logger log = LoggerFactory.getLogger(KafkaEventOutcomeProducer.class);

    private final KafkaTemplate<String, EventOutcome> kafkaTemplate;
    private final KafkaTopicsProperties topicsProperties;

    public KafkaEventOutcomeProducer(KafkaTemplate<String, EventOutcome> kafkaTemplate,
                                     KafkaTopicsProperties topicsProperties) {
        this.kafkaTemplate = kafkaTemplate;
        this.topicsProperties = topicsProperties;
    }

    @Override
    public void publish(EventOutcome eventOutcome) {
        String topic = topicsProperties.eventOutcomes();
        try {
            log.debug("Publishing event outcome to Kafka asynchronously. topic={}, eventId={}, eventName={}",
                    topic, eventOutcome.eventId(), eventOutcome.eventName());
            CompletableFuture<SendResult<String, EventOutcome>> sendFuture =
                    kafkaTemplate.send(topic, eventOutcome.eventId(), eventOutcome);
            sendFuture.whenComplete((success, failure) -> {
                if (failure != null) {
                    log.error("Failed to publish event outcome to Kafka asynchronously. topic={}, eventId={}",
                            topic, eventOutcome.eventId(), failure);
                    return;
                }
                if (success == null || success.getRecordMetadata() == null) {
                    log.debug("Event outcome accepted by Kafka asynchronously. topic={}, eventId={}",
                            topic, eventOutcome.eventId());
                    return;
                }
                log.debug("Event outcome accepted by Kafka asynchronously. topic={}, eventId={}, partition={}, offset={}",
                        topic, eventOutcome.eventId(), success.getRecordMetadata().partition(),
                        success.getRecordMetadata().offset());
            });
        } catch (RuntimeException exception) {
            log.error("Failed to publish event outcome to Kafka. topic={}, eventId={}",
                    topic, eventOutcome.eventId(), exception);
            throw new EventOutcomePublishException("Failed to publish event outcome", exception);
        }
    }
}
