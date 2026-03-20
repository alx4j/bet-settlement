package nda.homework.settlement;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.event.EventListener;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Component;

/**
 * In-process settlement handler used by the mocked RocketMQ producer substitute path.
 */
@Component
public class InProcessBetSettlementConsumer {
    private static final Logger log = LoggerFactory.getLogger(InProcessBetSettlementConsumer.class);

    private final BetSettlementService betSettlementService;

    public InProcessBetSettlementConsumer(BetSettlementService betSettlementService) {
        this.betSettlementService = betSettlementService;
    }

    /**
     * Consumes the mocked settlement event and finalises the referenced bet.
     */
    @Async("settlementHandoffExecutor")
    @EventListener
    public void onSettlementCommand(InProcessBetSettlementEvent event) {
        try {
            betSettlementService.process(event.betSettlementCommand());
            log.debug("Processed mocked settlement request. betId={}, eventId={}",
                    event.betSettlementCommand().betId(), event.betSettlementCommand().eventId());
        } catch (RuntimeException exception) {
            log.error("Failed mocked settlement processing. betId={}, eventId={}",
                    event.betSettlementCommand().betId(), event.betSettlementCommand().eventId(), exception);
        }
    }
}
