package nda.homework.settlement;

/**
 * Transport boundary for downstream settlement requests.
 */
public interface BetSettlementCommandPublisher {
    /**
     * Publishes one settlement request.
     */
    void publish(BetSettlementCommand betSettlementCommand);
}
