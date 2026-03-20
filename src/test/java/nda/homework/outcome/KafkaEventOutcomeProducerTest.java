package nda.homework.outcome;

import nda.homework.config.KafkaTopicsProperties;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;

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
        @DisplayName("sends the canonical outcome to the configured Kafka topic keyed by eventId")
        void publishSendsToConfiguredTopic() {
            EventOutcome eventOutcome = new EventOutcome("event-7", "Cup final", "winner-5");
            when(kafkaTemplate.send("event-outcomes", "event-7", eventOutcome))
                    .thenReturn(settlementInProgressFuture());

            producer.publish(eventOutcome);

            verify(kafkaTemplate).send("event-outcomes", "event-7", eventOutcome);
        }

        @Test
        @DisplayName("wraps send invocation failures in an EventOutcomePublishException")
        void publishWrapsKafkaFailures() {
            EventOutcome eventOutcome = new EventOutcome("event-7", "Cup final", "winner-5");
            when(kafkaTemplate.send("event-outcomes", "event-7", eventOutcome))
                    .thenThrow(new IllegalStateException("Kafka unavailable"));

            assertThatThrownBy(() -> producer.publish(eventOutcome))
                    .hasMessage("Failed to publish event outcome")
                    .isInstanceOf(EventOutcomePublishException.class);
        }

        @Test
        @DisplayName("does not wait for Kafka send completion before returning")
        void publishIsNonBlocking() {
            EventOutcome eventOutcome = new EventOutcome("event-7", "Cup final", "winner-5");
            when(kafkaTemplate.send("event-outcomes", "event-7", eventOutcome))
                    .thenReturn(settlementInProgressFuture());

            assertTimeoutPreemptively(Duration.ofMillis(1_000), () -> producer.publish(eventOutcome));
        }

        @Test
        @DisplayName("does not throw when the broker later reports an asynchronous send failure")
        void publishLeavesAsyncBrokerFailureOutOfTheCallerPath() {
            EventOutcome eventOutcome = new EventOutcome("event-7", "Cup final", "winner-5");
            CompletableFuture<SendResult<String, EventOutcome>> future = settlementInProgressFuture();
            when(kafkaTemplate.send("event-outcomes", "event-7", eventOutcome))
                    .thenReturn(future);

            assertThatCode(() -> {
                producer.publish(eventOutcome);
                future.completeExceptionally(new IllegalStateException("temporary send failure"));
            }).doesNotThrowAnyException();

            verify(kafkaTemplate).send("event-outcomes", "event-7", eventOutcome);
        }
    }

    private CompletableFuture<SendResult<String, EventOutcome>> settlementInProgressFuture() {
        return new CompletableFuture<>();
    }
}
