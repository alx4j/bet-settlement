package nda.homework.outcome.submission.persistence;

import nda.homework.outcome.submission.EventOutcomeSubmission;
import nda.homework.outcome.submission.EventOutcomeSubmissionRepository;
import nda.homework.outcome.submission.EventOutcomeSubmissionStatus;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.context.annotation.Import;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@DataJpaTest
@Import({EventOutcomeSubmissionJpaAdapter.class, EventOutcomeSubmissionEntityMapperImpl.class})
class EventOutcomeSubmissionJpaAdapterIntegrationTest {
    @Autowired
    private EventOutcomeSubmissionRepository repository;

    @Test
    @DisplayName("persists and retrieves an outcome submission by id")
    void saveAndFindByIdRoundTrips() {
        String submissionId = UUID.randomUUID().toString();
        EventOutcomeSubmission created = repository.save(new EventOutcomeSubmission(
                submissionId,
                "event-1",
                EventOutcomeSubmissionStatus.PENDING
        ));

        assertThat(repository.findById(submissionId))
                .hasValueSatisfying(submission -> {
                    assertThat(submission.submissionId()).isEqualTo(created.submissionId());
                    assertThat(submission.eventId()).isEqualTo("event-1");
                    assertThat(submission.status()).isEqualTo(EventOutcomeSubmissionStatus.PENDING);
                });
    }

    @Test
    @DisplayName("updates status for an existing submission")
    void updateStatusChangesStoredState() {
        String submissionId = UUID.randomUUID().toString();
        repository.save(new EventOutcomeSubmission(
                submissionId,
                "event-1",
                EventOutcomeSubmissionStatus.PENDING
        ));

        boolean updated = repository.updateStatus(submissionId, EventOutcomeSubmissionStatus.PROCESSED);

        assertThat(updated).isTrue();
        assertThat(repository.findById(submissionId))
                .get()
                .extracting(EventOutcomeSubmission::status)
                .isEqualTo(EventOutcomeSubmissionStatus.PROCESSED);
    }

    @Test
    @DisplayName("does not allow processed submissions to regress to failed")
    void updateStatusDoesNotRegressProcessedToFailed() {
        String submissionId = UUID.randomUUID().toString();
        repository.save(new EventOutcomeSubmission(
                submissionId,
                "event-1",
                EventOutcomeSubmissionStatus.PROCESSED
        ));

        boolean updated = repository.updateStatus(submissionId, EventOutcomeSubmissionStatus.FAILED);

        assertThat(updated).isFalse();
        assertThat(repository.findById(submissionId))
                .get()
                .extracting(EventOutcomeSubmission::status)
                .isEqualTo(EventOutcomeSubmissionStatus.PROCESSED);
    }

    @Test
    @DisplayName("allows a failed submission to recover to processed")
    void updateStatusAllowsFailedToProcessedTransition() {
        String submissionId = UUID.randomUUID().toString();
        repository.save(new EventOutcomeSubmission(
                submissionId,
                "event-1",
                EventOutcomeSubmissionStatus.FAILED
        ));

        boolean updated = repository.updateStatus(submissionId, EventOutcomeSubmissionStatus.PROCESSED);

        assertThat(updated).isTrue();
        assertThat(repository.findById(submissionId))
                .get()
                .extracting(EventOutcomeSubmission::status)
                .isEqualTo(EventOutcomeSubmissionStatus.PROCESSED);
    }
}
