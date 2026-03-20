package nda.homework.settlement;

import nda.homework.bet.BetRepository;
import nda.homework.bet.BetSettlementResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

/**
 * Applies idempotent settlement state transitions for downstream requests.
 */
@Service
public class BetSettlementService {
    private static final Logger log = LoggerFactory.getLogger(BetSettlementService.class);

    private final BetRepository betRepository;

    public BetSettlementService(BetRepository betRepository) {
        this.betRepository = betRepository;
    }

    /**
     * Marks the referenced bet as settled once.
     */
    public BetSettlementResult process(BetSettlementCommand betSettlementCommand) {
        BetSettlementResult result = betRepository.settle(betSettlementCommand.betId());
        log.info("Processed settlement request. betId={}, eventId={}, userId={}, result={}",
                betSettlementCommand.betId(), betSettlementCommand.eventId(),
                betSettlementCommand.userId(), result);
        return result;
    }
}
