package nda.homework.outcome.submission;

import nda.homework.outcome.EventOutcome;
import nda.homework.outcome.kafka.EventOutcomeProducer;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class EventOutcomeSubmissionServiceTest {
    private static final Executor DIRECT_EXECUTOR = Runnable::run;

    @Test
    @DisplayName("creates a pending submission, persists it, and triggers asynchronous publish with the same submission id")
    void publishCreatesPendingSubmissionAndStartsAsyncPublish() {
        EventOutcomeProducer producer = mock(EventOutcomeProducer.class);
        InMemoryEventOutcomeSubmissionRepository repository = new InMemoryEventOutcomeSubmissionRepository();
        EventOutcomeSubmissionService service = new EventOutcomeSubmissionService(producer, repository, DIRECT_EXECUTOR);
        EventOutcome eventOutcome = new EventOutcome("event-1", "Derby", "winner-9");
        CompletableFuture<Void> future = new CompletableFuture<>();
        AtomicReference<String> submittedId = new AtomicReference<>();
        when(producer.publish(eq(eventOutcome), any(String.class))).thenAnswer(invocation -> {
            submittedId.set(invocation.getArgument(1));
            return future;
        });

        EventOutcomeSubmission submission = service.publish(eventOutcome);

        assertThat(submission.status()).isEqualTo(EventOutcomeSubmissionStatus.PENDING);
        assertThat(submission.eventId()).isEqualTo("event-1");
        assertThat(submittedId.get()).isEqualTo(submission.submissionId());
        assertThat(repository.findById(submission.submissionId())).isPresent();
        assertThat(repository.findById(submission.submissionId()).get().status()).isEqualTo(EventOutcomeSubmissionStatus.PENDING);
    }

    @Test
    @DisplayName("marks submission as failed when Kafka send fails asynchronously")
    void publishMarksSubmissionFailedWhenAsyncSendFails() {
        EventOutcomeProducer producer = mock(EventOutcomeProducer.class);
        InMemoryEventOutcomeSubmissionRepository repository = new InMemoryEventOutcomeSubmissionRepository();
        EventOutcomeSubmissionService service = new EventOutcomeSubmissionService(producer, repository, DIRECT_EXECUTOR);
        EventOutcome eventOutcome = new EventOutcome("event-1", "Derby", "winner-9");
        CompletableFuture<Void> future = new CompletableFuture<>();
        when(producer.publish(any(EventOutcome.class), any(String.class))).thenReturn(future);

        EventOutcomeSubmission submission = service.publish(eventOutcome);
        future.completeExceptionally(new IllegalStateException("broker issue"));

        Awaitility.await()
                .atMost(Duration.ofSeconds(1))
                .untilAsserted(() -> assertThat(repository.findById(submission.submissionId()))
                        .get()
                        .extracting(EventOutcomeSubmission::status)
                        .isEqualTo(EventOutcomeSubmissionStatus.FAILED));
    }

    @Test
    @DisplayName("schedules async publish failure persistence on the configured executor")
    void publishSchedulesAsyncFailurePersistenceOnConfiguredExecutor() {
        EventOutcomeProducer producer = mock(EventOutcomeProducer.class);
        InMemoryEventOutcomeSubmissionRepository repository = new InMemoryEventOutcomeSubmissionRepository();
        DeferredExecutor deferredExecutor = new DeferredExecutor();
        EventOutcomeSubmissionService service = new EventOutcomeSubmissionService(producer, repository, deferredExecutor);
        EventOutcome eventOutcome = new EventOutcome("event-1", "Derby", "winner-9");
        CompletableFuture<Void> future = new CompletableFuture<>();
        when(producer.publish(any(EventOutcome.class), any(String.class))).thenReturn(future);

        EventOutcomeSubmission submission = service.publish(eventOutcome);
        future.completeExceptionally(new IllegalStateException("broker issue"));

        assertThat(repository.findById(submission.submissionId())).isPresent();
        assertThat(repository.findById(submission.submissionId()).get().status()).isEqualTo(EventOutcomeSubmissionStatus.PENDING);

        deferredExecutor.runPendingTask();

        assertThat(repository.findById(submission.submissionId())).isPresent();
        assertThat(repository.findById(submission.submissionId()).get().status()).isEqualTo(EventOutcomeSubmissionStatus.FAILED);
    }

    @Test
    @DisplayName("marks a submission as processed when called by status transition API")
    void markProcessedUpdatesStatus() {
        InMemoryEventOutcomeSubmissionRepository repository = new InMemoryEventOutcomeSubmissionRepository();
        String submissionId = UUID.randomUUID().toString();
        repository.save(new EventOutcomeSubmission(submissionId, "event-1", EventOutcomeSubmissionStatus.PENDING));
        EventOutcomeSubmissionService service = new EventOutcomeSubmissionService(mock(EventOutcomeProducer.class), repository, DIRECT_EXECUTOR);

        service.markProcessed(submissionId);

        assertThat(repository.findById(submissionId)).isPresent();
        assertThat(repository.findById(submissionId).get().status()).isEqualTo(EventOutcomeSubmissionStatus.PROCESSED);
    }

    @Test
    @DisplayName("does not regress a processed submission back to failed on late consumer failures")
    void markProcessedAndThenFailedDoesNotRegressStatus() {
        InMemoryEventOutcomeSubmissionRepository repository = new InMemoryEventOutcomeSubmissionRepository();
        String submissionId = UUID.randomUUID().toString();
        repository.save(new EventOutcomeSubmission(submissionId, "event-1", EventOutcomeSubmissionStatus.PENDING));
        EventOutcomeSubmissionService service = new EventOutcomeSubmissionService(mock(EventOutcomeProducer.class), repository, DIRECT_EXECUTOR);

        service.markProcessed(submissionId);
        service.markFailed(submissionId);

        assertThat(repository.findById(submissionId)).isPresent();
        assertThat(repository.findById(submissionId).get().status()).isEqualTo(EventOutcomeSubmissionStatus.PROCESSED);
    }

    @Test
    @DisplayName("allows recovery from failed to processed when a replay succeeds")
    void markFailedAndThenProcessedTransitionsToProcessed() {
        InMemoryEventOutcomeSubmissionRepository repository = new InMemoryEventOutcomeSubmissionRepository();
        String submissionId = UUID.randomUUID().toString();
        repository.save(new EventOutcomeSubmission(submissionId, "event-1", EventOutcomeSubmissionStatus.PENDING));
        EventOutcomeSubmissionService service = new EventOutcomeSubmissionService(mock(EventOutcomeProducer.class), repository, DIRECT_EXECUTOR);

        service.markFailed(submissionId);
        service.markProcessed(submissionId);

        assertThat(repository.findById(submissionId)).isPresent();
        assertThat(repository.findById(submissionId).get().status()).isEqualTo(EventOutcomeSubmissionStatus.PROCESSED);
    }

    private static class InMemoryEventOutcomeSubmissionRepository implements EventOutcomeSubmissionRepository {
        private final Map<String, EventOutcomeSubmission> storage = new ConcurrentHashMap<>();

        @Override
        public EventOutcomeSubmission save(EventOutcomeSubmission submission) {
            storage.put(submission.submissionId(), submission);
            return submission;
        }

        @Override
        public Optional<EventOutcomeSubmission> findById(String submissionId) {
            return Optional.ofNullable(storage.get(submissionId));
        }

        @Override
        public boolean updateStatus(String submissionId, EventOutcomeSubmissionStatus status) {
            EventOutcomeSubmission current = storage.get(submissionId);
            if (current == null) {
                return false;
            }
            if (status == EventOutcomeSubmissionStatus.FAILED && current.status() == EventOutcomeSubmissionStatus.PROCESSED) {
                return false;
            }
            storage.put(submissionId, new EventOutcomeSubmission(current.submissionId(), current.eventId(), status));
            return true;
        }
    }

    private static class DeferredExecutor implements Executor {
        private Runnable pendingTask;

        @Override
        public void execute(Runnable command) {
            pendingTask = command;
        }

        void runPendingTask() {
            if (pendingTask != null) {
                pendingTask.run();
                pendingTask = null;
            }
        }
    }
}
