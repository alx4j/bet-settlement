package nda.homework.outcome.kafka;

import nda.homework.config.kafka.KafkaTopicsProperties;
import nda.homework.outcome.EventOutcome;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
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
    public CompletableFuture<Void> publish(EventOutcome eventOutcome, String submissionId) {
        String topic = topicsProperties.eventOutcomes();
        try {
            ProducerRecord<String, EventOutcome> record = new ProducerRecord<>(topic, eventOutcome.eventId(), eventOutcome);
            record.headers().add(SUBMISSION_ID_HEADER, submissionId.getBytes(StandardCharsets.UTF_8));
            log.debug("Publishing event outcome to Kafka asynchronously. topic={}, eventId={}, eventName={}",
                    topic, eventOutcome.eventId(), eventOutcome.eventName());
            return kafkaTemplate.send(record).thenAccept(sendResult -> log.debug(
                    "Event outcome accepted by Kafka asynchronously. topic={}, eventId={}, partition={}, offset={}",
                    topic, eventOutcome.eventId(),
                    sendResult != null && sendResult.getRecordMetadata() != null ? sendResult.getRecordMetadata().partition() : null,
                    sendResult != null && sendResult.getRecordMetadata() != null ? sendResult.getRecordMetadata().offset() : null));
        } catch (RuntimeException exception) {
            throw new EventOutcomePublishException("Failed to publish event outcome", exception);
        }
    }
}
