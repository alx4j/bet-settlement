package nda.homework.api;

import nda.homework.outcome.EventOutcome;
import org.mapstruct.Mapper;
import org.mapstruct.MappingConstants;
import org.mapstruct.ReportingPolicy;

/**
 * Maps the HTTP outcome submission payload into the canonical domain event outcome.
 */
@Mapper(componentModel = MappingConstants.ComponentModel.SPRING, unmappedTargetPolicy = ReportingPolicy.ERROR)
public interface EventOutcomeRequestMapper {
    /**
     * Converts one validated HTTP request into the domain event outcome.
     */
    EventOutcome toEventOutcome(SubmitEventOutcomeRequest request);
}
