package nda.homework.bet;

import java.util.Collection;
import java.util.List;
import java.util.Optional;

/**
 * Bet storage boundary used by matching and settlement processing.
 */
public interface BetRepository {
    /**
     * Returns all unsettled bets for the supplied event identifier.
     */
    List<Bet> findUnsettledByEventId(String eventId);

    /**
     * Atomically claims all currently unsettled bets for the supplied event identifier.
     */
    List<Bet> claimUnsettledByEventId(String eventId);

    /**
     * Returns the current bet snapshot when present.
     */
    Optional<Bet> findById(String betId);

    /**
     * Attempts to mark the supplied bet as settled once.
     */
    BetSettlementResult settle(String betId);

    /**
     * Releases a previously claimed bet after a failed downstream handoff.
     */
    boolean releaseClaim(String betId);

    /**
     * Returns all stored bets for test support and local review visibility.
     */
    Collection<Bet> findAll();
}
