package nda.homework.outcome.submission.persistence;

import nda.homework.outcome.submission.EventOutcomeSubmissionStatus;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

/**
 * JPA persistence model for one outcome submission status row.
 */
@Entity
@Table(name = "event_outcome_submissions")
public class EventOutcomeSubmissionEntity {
    @Id
    @Column(name = "submission_id", nullable = false, length = 64)
    private String submissionId;

    @Column(name = "event_id", nullable = false, length = 64)
    private String eventId;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 16)
    private EventOutcomeSubmissionStatus status;

    protected EventOutcomeSubmissionEntity() {
    }

    public EventOutcomeSubmissionEntity(String submissionId, String eventId, EventOutcomeSubmissionStatus status) {
        this.submissionId = submissionId;
        this.eventId = eventId;
        this.status = status;
    }

    public String getSubmissionId() {
        return submissionId;
    }

    public void setSubmissionId(String submissionId) {
        this.submissionId = submissionId;
    }

    public String getEventId() {
        return eventId;
    }

    public void setEventId(String eventId) {
        this.eventId = eventId;
    }

    public EventOutcomeSubmissionStatus getStatus() {
        return status;
    }

    public void setStatus(EventOutcomeSubmissionStatus status) {
        this.status = status;
    }
}
