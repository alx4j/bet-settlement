package nda.homework.outcome.submission.persistence;

import nda.homework.outcome.submission.EventOutcomeSubmission;
import nda.homework.outcome.submission.EventOutcomeSubmissionRepository;
import nda.homework.outcome.submission.EventOutcomeSubmissionStatus;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.util.EnumSet;
import java.util.Optional;
import java.util.Set;

/**
 * JPA-backed implementation of outcome submission persistence.
 */
@Repository
public class EventOutcomeSubmissionJpaAdapter implements EventOutcomeSubmissionRepository {
    private final EventOutcomeSubmissionJpaRepository eventOutcomeSubmissionJpaRepository;
    private final EventOutcomeSubmissionEntityMapper eventOutcomeSubmissionEntityMapper;

    public EventOutcomeSubmissionJpaAdapter(EventOutcomeSubmissionJpaRepository eventOutcomeSubmissionJpaRepository,
                                           EventOutcomeSubmissionEntityMapper eventOutcomeSubmissionEntityMapper) {
        this.eventOutcomeSubmissionJpaRepository = eventOutcomeSubmissionJpaRepository;
        this.eventOutcomeSubmissionEntityMapper = eventOutcomeSubmissionEntityMapper;
    }

    @Override
    @Transactional
    public EventOutcomeSubmission save(EventOutcomeSubmission submission) {
        return eventOutcomeSubmissionEntityMapper.toDomain(
                eventOutcomeSubmissionJpaRepository.save(eventOutcomeSubmissionEntityMapper.toEntity(submission))
        );
    }

    @Override
    @Transactional(readOnly = true)
    public Optional<EventOutcomeSubmission> findById(String submissionId) {
        return eventOutcomeSubmissionJpaRepository.findById(submissionId)
                .map(eventOutcomeSubmissionEntityMapper::toDomain);
    }

    @Override
    @Transactional
    public boolean updateStatus(String submissionId, EventOutcomeSubmissionStatus status) {
        Set<EventOutcomeSubmissionStatus> allowedCurrentStatuses = allowedCurrentStatusesFor(status);
        return eventOutcomeSubmissionJpaRepository.transitionStatus(submissionId, allowedCurrentStatuses, status) > 0;
    }

    private Set<EventOutcomeSubmissionStatus> allowedCurrentStatusesFor(EventOutcomeSubmissionStatus targetStatus) {
        return switch (targetStatus) {
            case PROCESSED -> EnumSet.of(EventOutcomeSubmissionStatus.PENDING, EventOutcomeSubmissionStatus.FAILED);
            case FAILED -> EnumSet.of(EventOutcomeSubmissionStatus.PENDING);
            case PENDING -> EnumSet.of(EventOutcomeSubmissionStatus.PENDING);
        };
    }
}
