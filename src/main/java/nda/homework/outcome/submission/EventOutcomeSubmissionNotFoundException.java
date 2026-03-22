package nda.homework.outcome.submission;

/**
 * Raised when a submission id does not resolve to a tracked outcome submission.
 */
public class EventOutcomeSubmissionNotFoundException extends RuntimeException {
    private final String submissionId;

    public EventOutcomeSubmissionNotFoundException(String submissionId) {
        super("Outcome submission not found: " + submissionId);
        this.submissionId = submissionId;
    }

    public String submissionId() {
        return submissionId;
    }
}

