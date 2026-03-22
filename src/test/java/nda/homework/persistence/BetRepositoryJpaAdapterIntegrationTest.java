package nda.homework.persistence;

import nda.homework.bet.Bet;
import nda.homework.bet.BetRepository;
import nda.homework.bet.BetSettlementResult;
import nda.homework.bet.BetState;
import nda.homework.bet.persistence.BetEntityMapperImpl;
import nda.homework.bet.persistence.BetRepositoryJpaAdapter;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.context.annotation.Import;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@DataJpaTest
@Import({BetRepositoryJpaAdapter.class, BetEntityMapperImpl.class})
class BetRepositoryJpaAdapterIntegrationTest {
    @Autowired
    private BetRepository repository;

    @Nested
    class LookupAndClaim {
        @Test
        @DisplayName("findUnsettledByEventId returns only unsettled bets for the requested event")
        void findUnsettledByEventIdReturnsOnlyUnsettledMatches() {
            List<Bet> result = repository.findUnsettledByEventId("event-1");

            assertThat(result)
                    .extracting(Bet::betId)
                    .containsExactly("bet-1", "bet-2");
        }

        @Test
        @DisplayName("claimUnsettledByEventId claims only unsettled bets for the requested event")
        void claimUnsettledByEventIdClaimsOnlyEligibleBets() {
            List<Bet> result = repository.claimUnsettledByEventId("event-1");

            assertThat(result)
                    .extracting(Bet::betId)
                    .containsExactly("bet-1", "bet-2");
            assertThat(repository.findById("bet-1")).get().extracting(Bet::state).isEqualTo(BetState.SETTLING);
            assertThat(repository.findUnsettledByEventId("event-1")).isEmpty();
        }

        @Test
        @DisplayName("claimUnsettledByEventId returns no bets when the event is unknown")
        void claimUnsettledByEventIdReturnsEmptyForUnknownEvent() {
            assertThat(repository.claimUnsettledByEventId("missing-event")).isEmpty();
        }
    }

    @Nested
    class Settle {
        @Test
        @DisplayName("returns UPDATED and changes the stored state on the first request")
        void settleUpdatesAnUnsettledBet() {
            BetSettlementResult result = repository.settle("bet-1");

            assertThat(result).isEqualTo(BetSettlementResult.UPDATED);
            assertThat(repository.findById("bet-1")).get().extracting(Bet::state).isEqualTo(BetState.SETTLED);
        }

        @Test
        @DisplayName("returns UPDATED for a previously claimed bet")
        void settleUpdatesAClaimedBet() {
            repository.claimUnsettledByEventId("event-1");

            BetSettlementResult result = repository.settle("bet-1");

            assertThat(result).isEqualTo(BetSettlementResult.UPDATED);
            assertThat(repository.findById("bet-1")).get().extracting(Bet::state).isEqualTo(BetState.SETTLED);
        }

        @Test
        @DisplayName("returns ALREADY_SETTLED when the bet was already finalised")
        void settleReturnsAlreadySettledForSettledBet() {
            assertThat(repository.settle("bet-4")).isEqualTo(BetSettlementResult.ALREADY_SETTLED);
        }

        @Test
        @DisplayName("returns NOT_FOUND when no bet exists for the supplied id")
        void settleReturnsNotFoundForUnknownBet() {
            assertThat(repository.settle("missing-bet")).isEqualTo(BetSettlementResult.NOT_FOUND);
        }
    }

    @Nested
    class ReleaseClaim {
        @Test
        @DisplayName("returns the bet to unsettled after a failed handoff")
        void releaseClaimReturnsClaimedBetToUnsettled() {
            repository.claimUnsettledByEventId("event-1");

            boolean released = repository.releaseClaim("bet-1");

            assertThat(released).isTrue();
            assertThat(repository.findById("bet-1")).get().extracting(Bet::state).isEqualTo(BetState.UNSETTLED);
        }

        @Test
        @DisplayName("returns false when the bet is not currently claimed")
        void releaseClaimReturnsFalseForUnclaimedBet() {
            assertThat(repository.releaseClaim("bet-1")).isFalse();
        }
    }
}
