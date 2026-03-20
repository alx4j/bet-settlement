package nda.homework.jpa;

import nda.homework.bet.Bet;
import org.mapstruct.Mapper;
import org.mapstruct.MappingConstants;
import org.mapstruct.ReportingPolicy;

/**
 * Maps persisted bet entities to their domain representation and back.
 */
@Mapper(componentModel = MappingConstants.ComponentModel.SPRING, unmappedTargetPolicy = ReportingPolicy.ERROR)
public interface BetEntityMapper {
    /**
     * Converts one persisted bet entity into the domain projection used by services.
     */
    Bet toDomain(BetJpaEntity entity);

    /**
     * Converts one domain bet into its persistence representation.
     */
    BetJpaEntity toEntity(Bet bet);
}
