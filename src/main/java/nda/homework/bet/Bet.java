package nda.homework.bet;

import java.math.BigDecimal;

/**
 * Stored bet used by settlement matching and finalization.
 *
 * @param betId            unique bet identifier
 * @param userId           owning user identifier
 * @param eventId          related event identifier
 * @param eventMarketId    related market identifier
 * @param eventWinnerId    bet-side winner identifier, named to match the original assignment wording
 * @param betAmount        wager amount
 * @param state            internal settlement lifecycle field used by this implementation for idempotency and claim/release flow
 */
public record Bet(
        String betId,
        String userId,
        String eventId,
        String eventMarketId,
        String eventWinnerId,
        BigDecimal betAmount,
        BetState state
) {
}
