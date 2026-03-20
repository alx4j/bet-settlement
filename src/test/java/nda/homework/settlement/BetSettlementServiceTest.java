package nda.homework.settlement;

import nda.homework.bet.Bet;
import nda.homework.bet.BetSettlementResult;
import nda.homework.bet.BetState;
import nda.homework.bet.InMemoryBetRepository;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigDecimal;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

class BetSettlementServiceTest {
    @Nested
    class Process {
        @ParameterizedTest(name = "{index}: initial state {0} -> {1}")
        @MethodSource("nda.homework.settlement.BetSettlementServiceTest#knownBetResults")
        @DisplayName("returns the expected result for each supported known-bet state")
        void processReturnsExpectedResultForKnownBet(BetState initialState,
                                                     BetSettlementResult expectedResult,
                                                     BetState expectedStoredState) {
            InMemoryBetRepository repository = new InMemoryBetRepository(List.of(
                    new Bet("bet-1", "user-1", "event-1", "market-1", "winner-1", BigDecimal.TEN, initialState)
            ));
            BetSettlementService service = new BetSettlementService(repository);

            BetSettlementResult result = service.process(request("bet-1"));

            assertThat(result).isEqualTo(expectedResult);
            assertThat(repository.findById("bet-1")).get().extracting(Bet::state).isEqualTo(expectedStoredState);
        }

        @Test
        @DisplayName("returns NOT_FOUND when the bet does not exist")
        void processReturnsNotFoundForUnknownBet() {
            BetSettlementService service = new BetSettlementService(new InMemoryBetRepository(List.of()));

            BetSettlementResult result = service.process(request("missing-bet"));

            assertThat(result).isEqualTo(BetSettlementResult.NOT_FOUND);
        }

        @Test
        @DisplayName("uses the bet id as the settlement key regardless of the other command fields")
        void processUsesBetIdAsTheSettlementKey() {
            InMemoryBetRepository repository = new InMemoryBetRepository(List.of(
                    new Bet("bet-1", "user-1", "event-1", "market-1", "winner-1", BigDecimal.TEN, BetState.UNSETTLED)
            ));
            BetSettlementService service = new BetSettlementService(repository);

            BetSettlementResult result = service.process(new BetSettlementCommand(
                    "bet-1", "different-user", "other-event", "other-market", BigDecimal.valueOf(999), "Other event"));

            assertThat(result).isEqualTo(BetSettlementResult.UPDATED);
            assertThat(repository.findById("bet-1")).get().extracting(Bet::state).isEqualTo(BetState.SETTLED);
        }
    }

    private static Stream<Arguments> knownBetResults() {
        return Stream.of(
                Arguments.of(BetState.UNSETTLED, BetSettlementResult.UPDATED, BetState.SETTLED),
                Arguments.of(BetState.SETTLING, BetSettlementResult.UPDATED, BetState.SETTLED),
                Arguments.of(BetState.SETTLED, BetSettlementResult.ALREADY_SETTLED, BetState.SETTLED)
        );
    }

    private BetSettlementCommand request(String betId) {
        return new BetSettlementCommand(betId, "user-1", "event-1", "market-1", BigDecimal.TEN, "Derby");
    }
}
