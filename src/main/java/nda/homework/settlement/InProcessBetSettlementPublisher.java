package nda.homework.settlement;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.stereotype.Component;

/**
 * Mocked RocketMQ producer substitute used when the assignment allows logging the payload instead of using a real broker.
 */
@Component
public class InProcessBetSettlementPublisher implements BetSettlementCommandPublisher {
    private static final Logger log = LoggerFactory.getLogger(InProcessBetSettlementPublisher.class);

    private final ApplicationEventPublisher applicationEventPublisher;

    public InProcessBetSettlementPublisher(ApplicationEventPublisher applicationEventPublisher) {
        this.applicationEventPublisher = applicationEventPublisher;
    }

    @Override
    public void publish(BetSettlementCommand betSettlementCommand) {
        log.debug("Publishing settlement request through mocked RocketMQ producer substitute. betId={}, eventId={}, eventName={}",
                betSettlementCommand.betId(), betSettlementCommand.eventId(), betSettlementCommand.eventName());
        applicationEventPublisher.publishEvent(new InProcessBetSettlementEvent(betSettlementCommand));
    }
}
