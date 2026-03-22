package nda.homework.outcome.submission.persistence;

import nda.homework.outcome.submission.EventOutcomeSubmissionStatus;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.Collection;

/**
 * Spring Data JPA access to outcome submission records.
 */
public interface EventOutcomeSubmissionJpaRepository extends JpaRepository<EventOutcomeSubmissionEntity, String> {

    /**
     * Updates one submission status only when its current status is in the allow-list.
     *
     * @param submissionId  submission identifier
     * @param allowedStatuses statuses that are allowed to transition
     * @param newStatus target status
     * @return number of updated rows
     */
    @Modifying(clearAutomatically = true)
    @Query("""
            update EventOutcomeSubmissionEntity e
            set e.status = :newStatus
            where e.submissionId = :submissionId and e.status in :allowedStatuses
            """)
    int transitionStatus(@Param("submissionId") String submissionId,
                         @Param("allowedStatuses") Collection<EventOutcomeSubmissionStatus> allowedStatuses,
                         @Param("newStatus") EventOutcomeSubmissionStatus newStatus);
}
