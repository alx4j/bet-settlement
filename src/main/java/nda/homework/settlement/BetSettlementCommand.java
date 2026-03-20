package nda.homework.settlement;

import java.math.BigDecimal;

/**
 * Canonical downstream settlement request.
 *
 * @param betId         unique bet identifier
 * @param userId        owning user identifier
 * @param eventId       related event identifier
 * @param eventMarketId related market identifier
 * @param betAmount     wager amount
 * @param eventName     event display name for observability
 */
public record BetSettlementCommand(
        String betId,
        String userId,
        String eventId,
        String eventMarketId,
        BigDecimal betAmount,
        String eventName
) {
}
