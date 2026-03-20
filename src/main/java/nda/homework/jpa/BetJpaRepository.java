package nda.homework.jpa;

import nda.homework.bet.BetState;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;

/**
 * Spring Data JPA access to persisted bets.
 */
public interface BetJpaRepository extends JpaRepository<BetJpaEntity, String> {
    /**
     * Returns bets for one event and state ordered by stable identifier.
     */
    List<BetJpaEntity> findByEventIdAndStateOrderByBetIdAsc(String eventId, BetState state);

    /**
     * Claims one bet when it is still unsettled.
     */
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query("""
            update BetJpaEntity bet
            set bet.state = :targetState
            where bet.betId = :betId and bet.state = :expectedState
            """)
    int updateState(@Param("betId") String betId,
                    @Param("expectedState") BetState expectedState,
                    @Param("targetState") BetState targetState);

    /**
     * Finalises one bet when it is currently in one of the supplied states.
     */
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query("""
            update BetJpaEntity bet
            set bet.state = :targetState
            where bet.betId = :betId and bet.state in :expectedStates
            """)
    int updateStateIn(@Param("betId") String betId,
                      @Param("expectedStates") List<BetState> expectedStates,
                      @Param("targetState") BetState targetState);
}
