package nda.homework.settlement;

import nda.homework.bet.Bet;
import nda.homework.bet.BetRepository;
import nda.homework.outcome.EventOutcome;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.List;

/**
 * Matches event outcomes to unsettled bets and creates downstream settlement requests.
 */
@Service
public class BetSettlementOrchestrator {
    private static final Logger log = LoggerFactory.getLogger(BetSettlementOrchestrator.class);

    private final BetRepository betRepository;
    private final BetSettlementCommandPublisher betSettlementCommandPublisher;

    public BetSettlementOrchestrator(BetRepository betRepository,
                                     BetSettlementCommandPublisher betSettlementCommandPublisher) {
        this.betRepository = betRepository;
        this.betSettlementCommandPublisher = betSettlementCommandPublisher;
    }

    /**
     * Processes one event outcome and publishes one settlement request per bet that can be claimed as unsettled.
     */
    public void process(EventOutcome eventOutcome) {
        List<Bet> betsToSettle = betRepository.claimUnsettledByEventId(eventOutcome.eventId());
        log.info("Claimed unsettled bets for event outcome settlement. eventId={}, claimedBetCount={}",
                eventOutcome.eventId(), betsToSettle.size());
        for (int index = 0; index < betsToSettle.size(); index++) {
            Bet bet = betsToSettle.get(index);
            try {
                betSettlementCommandPublisher.publish(toBetSettlementCommand(bet, eventOutcome));
            } catch (RuntimeException exception) {
                log.warn("Failed to hand off settlement command. eventId={}, betId={}, failedCommandIndex={}, claimedBetCount={}",
                        eventOutcome.eventId(), bet.betId(), index, betsToSettle.size(), exception);
                releaseClaims(betsToSettle, index);
                throw exception;
            }
        }
        log.info("Published settlement commands for claimed bets. eventId={}, handoffCount={}",
                eventOutcome.eventId(), betsToSettle.size());
    }

    private void releaseClaims(List<Bet> claimedBets, int failedIndex) {
        for (int index = failedIndex; index < claimedBets.size(); index++) {
            Bet claimedBet = claimedBets.get(index);
            boolean released = betRepository.releaseClaim(claimedBet.betId());
            log.warn("Released settlement claim after handoff failure. betId={}, eventId={}, released={}",
                    claimedBet.betId(), claimedBet.eventId(), released);
        }
    }

    private BetSettlementCommand toBetSettlementCommand(Bet bet, EventOutcome eventOutcome) {
        return new BetSettlementCommand(
                bet.betId(),
                bet.userId(),
                bet.eventId(),
                bet.eventMarketId(),
                bet.betAmount(),
                eventOutcome.eventName()
        );
    }
}
