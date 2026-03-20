package nda.homework.outcome;

/**
 * Transport boundary for publishing event outcomes.
 */
public interface EventOutcomeProducer {
    /**
     * Publishes the supplied outcome to the configured transport.
     */
    void publish(EventOutcome eventOutcome);
}
