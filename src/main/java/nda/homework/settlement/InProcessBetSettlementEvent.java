package nda.homework.settlement;

/**
 * In-process settlement event used by the mocked RocketMQ producer substitute path.
 *
 * @param betSettlementCommand canonical settlement command payload
 */
public record InProcessBetSettlementEvent(BetSettlementCommand betSettlementCommand) {
}
