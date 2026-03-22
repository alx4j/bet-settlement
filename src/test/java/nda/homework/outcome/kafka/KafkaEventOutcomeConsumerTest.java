package nda.homework.outcome.kafka;

import nda.homework.outcome.EventOutcome;
import nda.homework.outcome.submission.EventOutcomeSubmissionService;
import nda.homework.outcome.submission.MissingSubmissionIdHeaderException;
import nda.homework.settlement.BetSettlementOrchestrator;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

/**
 * Unit tests for event outcome consumer status transitions and observability signals.
 */
class KafkaEventOutcomeConsumerTest {
    @Test
    @DisplayName("marks processed when submission id header is present")
    void onEventOutcomeMarksProcessedWhenSubmissionIdIsAvailable() {
        BetSettlementOrchestrator orchestrator = mock(BetSettlementOrchestrator.class);
        EventOutcomeSubmissionService service = mock(EventOutcomeSubmissionService.class);
        KafkaEventOutcomeConsumer consumer = new KafkaEventOutcomeConsumer(orchestrator, service);
        EventOutcome eventOutcome = new EventOutcome("event-1", "Derby", "winner-9");

        consumer.onEventOutcome(eventOutcome, "event-outcomes", 1, 100L,
                "submission-1".getBytes(StandardCharsets.UTF_8));

        verify(orchestrator).process(eventOutcome);
        verify(service).markProcessed("submission-1");
        verify(service, never()).markFailed(anyString());
    }

    @Test
    @DisplayName("rejects the message before processing when submission id header is missing")
    void onEventOutcomeRejectsMessageWhenSubmissionIdIsMissing() {
        BetSettlementOrchestrator orchestrator = mock(BetSettlementOrchestrator.class);
        EventOutcomeSubmissionService service = mock(EventOutcomeSubmissionService.class);
        KafkaEventOutcomeConsumer consumer = new KafkaEventOutcomeConsumer(orchestrator, service);
        EventOutcome eventOutcome = new EventOutcome("event-1", "Derby", "winner-9");

        assertThatThrownBy(() -> consumer.onEventOutcome(eventOutcome, "event-outcomes", 1, 101L, null))
                .isInstanceOf(MissingSubmissionIdHeaderException.class)
                .hasMessageContaining("submissionId");

        verify(orchestrator, never()).process(eventOutcome);
        verify(service, never()).markProcessed(anyString());
        verify(service, never()).markFailed(anyString());
    }

    @Test
    @DisplayName("marks failed when processing fails and submission id header is present")
    void onEventOutcomeMarksFailedOnConsumerProcessingFailure() {
        BetSettlementOrchestrator orchestrator = mock(BetSettlementOrchestrator.class);
        EventOutcomeSubmissionService service = mock(EventOutcomeSubmissionService.class);
        KafkaEventOutcomeConsumer consumer = new KafkaEventOutcomeConsumer(orchestrator, service);
        EventOutcome eventOutcome = new EventOutcome("event-1", "Derby", "winner-9");
        RuntimeException failure = new RuntimeException("consumer failure");
        doThrow(failure).when(orchestrator).process(eventOutcome);

        assertThatThrownBy(() ->
                consumer.onEventOutcome(eventOutcome, "event-outcomes", 1, 102L,
                        "submission-1".getBytes(StandardCharsets.UTF_8))).isSameAs(failure);

        verify(orchestrator).process(eventOutcome);
        verify(service).markFailed("submission-1");
    }

    @Test
    @DisplayName("rejects the message before processing when submission id header is blank")
    void onEventOutcomeRejectsMessageWhenSubmissionIdIsBlank() {
        BetSettlementOrchestrator orchestrator = mock(BetSettlementOrchestrator.class);
        EventOutcomeSubmissionService service = mock(EventOutcomeSubmissionService.class);
        KafkaEventOutcomeConsumer consumer = new KafkaEventOutcomeConsumer(orchestrator, service);
        EventOutcome eventOutcome = new EventOutcome("event-1", "Derby", "winner-9");

        assertThatThrownBy(() -> consumer.onEventOutcome(eventOutcome, "event-outcomes", 1, 103L, " ".getBytes(StandardCharsets.UTF_8)))
                .isInstanceOf(MissingSubmissionIdHeaderException.class)
                .hasMessageContaining("submissionId");

        verify(orchestrator, never()).process(eventOutcome);
        verify(service, never()).markFailed(anyString());
        verify(service, never()).markProcessed(anyString());
    }
}
