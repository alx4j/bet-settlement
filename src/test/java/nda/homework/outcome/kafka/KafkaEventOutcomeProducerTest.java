package nda.homework.outcome.kafka;

import nda.homework.config.kafka.KafkaTopicsProperties;
import nda.homework.outcome.EventOutcome;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class KafkaEventOutcomeProducerTest {
    @SuppressWarnings("unchecked")
    private final KafkaTemplate<String, EventOutcome> kafkaTemplate = mock(KafkaTemplate.class);
    private final KafkaEventOutcomeProducer producer =
            new KafkaEventOutcomeProducer(kafkaTemplate, new KafkaTopicsProperties("event-outcomes", "bet-settlements"));

    @Nested
    class Publish {
        @Test
        @DisplayName("sends the canonical outcome to the configured topic with event key and submission id header")
        void publishSendsToConfiguredTopicWithCorrelation() throws Exception {
            EventOutcome eventOutcome = new EventOutcome("event-7", "Cup final", "winner-5");
            when(kafkaTemplate.send(org.mockito.ArgumentMatchers.<ProducerRecord<String, EventOutcome>>any()))
                    .thenReturn(settlementInProgressFuture());

            producer.publish(eventOutcome, "submission-1");

            ArgumentCaptor<ProducerRecord<String, EventOutcome>> argumentCaptor =
                    ArgumentCaptor.forClass((Class) ProducerRecord.class);
            verify(kafkaTemplate).send(argumentCaptor.capture());
            ProducerRecord<String, EventOutcome> record = argumentCaptor.getValue();
            assertThat(record.topic()).isEqualTo("event-outcomes");
            assertThat(record.key()).isEqualTo("event-7");
            assertThat(record.value()).isEqualTo(eventOutcome);
            assertThat(new String(record.headers()
                    .lastHeader(EventOutcomeProducer.SUBMISSION_ID_HEADER).value(), StandardCharsets.UTF_8))
                    .isEqualTo("submission-1");
        }

        @Test
        @DisplayName("wraps send invocation failures in an EventOutcomePublishException")
        void publishWrapsKafkaFailures() {
            EventOutcome eventOutcome = new EventOutcome("event-7", "Cup final", "winner-5");
            when(kafkaTemplate.send(org.mockito.ArgumentMatchers.<ProducerRecord<String, EventOutcome>>any()))
                    .thenThrow(new IllegalStateException("Kafka unavailable"));

            assertThatThrownBy(() -> producer.publish(eventOutcome, "submission-1"))
                    .hasMessage("Failed to publish event outcome")
                    .isInstanceOf(EventOutcomePublishException.class);
        }

        @Test
        @DisplayName("does not wait for Kafka send completion before returning")
        void publishIsNonBlocking() {
            EventOutcome eventOutcome = new EventOutcome("event-7", "Cup final", "winner-5");
            when(kafkaTemplate.send(org.mockito.ArgumentMatchers.<ProducerRecord<String, EventOutcome>>any()))
                    .thenReturn(settlementInProgressFuture());

            assertTimeoutPreemptively(Duration.ofMillis(1_000), () -> producer.publish(eventOutcome, "submission-1"));
        }

        @Test
        @DisplayName("does not throw when the broker later reports an asynchronous send failure")
        void publishLeavesAsyncBrokerFailureOutOfTheCallerPath() {
            EventOutcome eventOutcome = new EventOutcome("event-7", "Cup final", "winner-5");
            CompletableFuture<SendResult<String, EventOutcome>> future = settlementInProgressFuture();
            when(kafkaTemplate.send(org.mockito.ArgumentMatchers.<ProducerRecord<String, EventOutcome>>any()))
                    .thenReturn(future);

            assertThatCode(() -> {
                producer.publish(eventOutcome, "submission-1");
                future.completeExceptionally(new IllegalStateException("temporary send failure"));
            }).doesNotThrowAnyException();
        }
    }

    private CompletableFuture<SendResult<String, EventOutcome>> settlementInProgressFuture() {
        return new CompletableFuture<>();
    }
}
