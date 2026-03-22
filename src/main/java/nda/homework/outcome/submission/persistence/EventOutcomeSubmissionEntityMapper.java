package nda.homework.outcome.submission.persistence;

import nda.homework.outcome.submission.EventOutcomeSubmission;
import org.mapstruct.Mapper;
import org.mapstruct.MappingConstants;
import org.mapstruct.ReportingPolicy;

/**
 * Maps persisted outcome submission records to their domain representation and back.
 */
@Mapper(componentModel = MappingConstants.ComponentModel.SPRING, unmappedTargetPolicy = ReportingPolicy.ERROR)
public interface EventOutcomeSubmissionEntityMapper {
    /**
     * Converts one persisted record to the domain submission model.
     */
    EventOutcomeSubmission toDomain(EventOutcomeSubmissionEntity entity);

    /**
     * Converts one domain submission to its persistence representation.
     */
    EventOutcomeSubmissionEntity toEntity(EventOutcomeSubmission submission);
}
