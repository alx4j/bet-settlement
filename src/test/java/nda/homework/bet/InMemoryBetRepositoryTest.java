package nda.homework.bet;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigDecimal;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static java.util.stream.Collectors.toList;

class InMemoryBetRepositoryTest {
    private final InMemoryBetRepository repository = new InMemoryBetRepository(List.of(
            new Bet("bet-1", "user-1", "event-1", "market-1", "winner-1", BigDecimal.TEN, BetState.UNSETTLED),
            new Bet("bet-2", "user-2", "event-1", "market-1", "winner-2", BigDecimal.ONE, BetState.SETTLED),
            new Bet("bet-3", "user-3", "event-2", "market-4", "winner-3", BigDecimal.valueOf(15), BetState.UNSETTLED)
    ));

    @Nested
    class LookupAndClaim {
        @Test
        @DisplayName("findUnsettledByEventId returns only unsettled bets for the requested event")
        void findUnsettledByEventIdReturnsOnlyUnsettledMatches() {
            List<Bet> result = repository.findUnsettledByEventId("event-1");

            assertThat(result)
                    .extracting(Bet::betId)
                    .containsExactly("bet-1");
        }

        @Test
        @DisplayName("claimUnsettledByEventId claims only unsettled bets for the requested event")
        void claimUnsettledByEventIdClaimsOnlyEligibleBets() {
            List<Bet> result = repository.claimUnsettledByEventId("event-1");

            assertThat(result)
                    .extracting(Bet::betId)
                    .containsExactly("bet-1");
            assertThat(repository.findById("bet-1")).get().extracting(Bet::state).isEqualTo(BetState.SETTLING);
            assertThat(repository.findUnsettledByEventId("event-1")).isEmpty();
        }

        @Test
        @DisplayName("claimUnsettledByEventId returns an empty result when the event does not exist")
        void claimUnsettledByEventIdReturnsEmptyForUnknownEvent() {
            assertThat(repository.claimUnsettledByEventId("missing-event")).isEmpty();
        }
    }

    @Nested
    class Settle {
        @ParameterizedTest(name = "{index}: initial state {0} -> {1}")
        @MethodSource("nda.homework.bet.InMemoryBetRepositoryTest#settleResults")
        @DisplayName("returns the expected result for each supported stored state")
        void settleReturnsExpectedResult(BetState initialState,
                                         BetSettlementResult expectedResult,
                                         BetState expectedStoredState) {
            InMemoryBetRepository statefulRepository = new InMemoryBetRepository(List.of(
                    new Bet("bet-x", "user-1", "event-1", "market-1", "winner-1", BigDecimal.TEN, initialState)
            ));

            BetSettlementResult result = statefulRepository.settle("bet-x");

            assertThat(result).isEqualTo(expectedResult);
            assertThat(statefulRepository.findById("bet-x")).get().extracting(Bet::state).isEqualTo(expectedStoredState);
        }

        @Test
        @DisplayName("returns NOT_FOUND when no bet exists for the supplied id")
        void settleReturnsNotFoundForUnknownBet() {
            BetSettlementResult result = repository.settle("missing-bet");

            assertThat(result).isEqualTo(BetSettlementResult.NOT_FOUND);
        }

        @Test
        @DisplayName("settled bets are removed from unsettled index immediately")
        void settleRemovesBetFromUnsettledIndex() {
            repository.settle("bet-1");

            List<Bet> unsettledAfterSettle = repository.findUnsettledByEventId("event-1");
            assertThat(unsettledAfterSettle).isEmpty();
        }

        @Test
        @DisplayName("settle is atomic and idempotent under concurrent updates")
        void settleIsAtomicAndIdempotentUnderConcurrentCalls() throws Exception {
            InMemoryBetRepository concurrentRepository = new InMemoryBetRepository(List.of(
                    new Bet("bet-race", "user-7", "event-race", "market-race", "winner-x", BigDecimal.ONE, BetState.UNSETTLED)
            ));
            ExecutorService executor = Executors.newFixedThreadPool(16);

            try {
                List<Callable<BetSettlementResult>> tasks = IntStream.range(0, 24)
                        .mapToObj(i -> (Callable<BetSettlementResult>) () -> concurrentRepository.settle("bet-race"))
                        .toList();

                List<BetSettlementResult> results = executor.invokeAll(tasks).stream()
                        .map(future -> {
                            try {
                                return future.get();
                            } catch (InterruptedException | ExecutionException e) {
                                throw new RuntimeException(e);
                            }
                        })
                        .collect(toList());

                long updatedCount = results.stream()
                        .filter(result -> result == BetSettlementResult.UPDATED)
                        .count();
                long alreadySettledCount = results.stream()
                        .filter(result -> result == BetSettlementResult.ALREADY_SETTLED)
                        .count();

                assertThat(updatedCount).isEqualTo(1);
                assertThat(alreadySettledCount).isEqualTo(23);
                assertThat(concurrentRepository.findById("bet-race")).get().extracting(Bet::state).isEqualTo(BetState.SETTLED);
            } finally {
                executor.shutdown();
                executor.awaitTermination(2, TimeUnit.SECONDS);
            }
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
            assertThat(repository.findUnsettledByEventId("event-1"))
                    .extracting(Bet::betId)
                    .containsExactly("bet-1");
        }

        @ParameterizedTest(name = "{index}: state {0}")
        @MethodSource("nda.homework.bet.InMemoryBetRepositoryTest#nonClaimedStates")
        @DisplayName("returns false when the bet is not currently claimed")
        void releaseClaimReturnsFalseWhenBetIsNotClaimed(BetState initialState) {
            InMemoryBetRepository statefulRepository = new InMemoryBetRepository(List.of(
                    new Bet("bet-x", "user-1", "event-1", "market-1", "winner-1", BigDecimal.TEN, initialState)
            ));

            assertThat(statefulRepository.releaseClaim("bet-x")).isFalse();
            assertThat(statefulRepository.findById("bet-x")).get().extracting(Bet::state).isEqualTo(initialState);
        }

        @Test
        @DisplayName("returns false when the bet does not exist")
        void releaseClaimReturnsFalseForUnknownBet() {
            assertThat(repository.releaseClaim("missing-bet")).isFalse();
        }
    }

    private static Stream<Arguments> settleResults() {
        return Stream.of(
                Arguments.of(BetState.UNSETTLED, BetSettlementResult.UPDATED, BetState.SETTLED),
                Arguments.of(BetState.SETTLING, BetSettlementResult.UPDATED, BetState.SETTLED),
                Arguments.of(BetState.SETTLED, BetSettlementResult.ALREADY_SETTLED, BetState.SETTLED)
        );
    }

    private static Stream<BetState> nonClaimedStates() {
        return Stream.of(BetState.UNSETTLED, BetState.SETTLED);
    }
}
