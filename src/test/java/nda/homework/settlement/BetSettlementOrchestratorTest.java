package nda.homework.settlement;

import nda.homework.bet.Bet;
import nda.homework.bet.BetState;
import nda.homework.bet.InMemoryBetRepository;
import nda.homework.outcome.EventOutcome;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.math.BigDecimal;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.IntStream;

import static java.util.stream.Collectors.toList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

class BetSettlementOrchestratorTest {
    private final BetSettlementCommandPublisher betSettlementCommandPublisher = mock(BetSettlementCommandPublisher.class);
    private final BetSettlementOrchestrator service = new BetSettlementOrchestrator(
            new InMemoryBetRepository(List.of(
                    new Bet("bet-1", "user-1", "event-1", "market-1", "winner-1", BigDecimal.TEN, BetState.UNSETTLED),
                    new Bet("bet-2", "user-2", "event-1", "market-1", "winner-2", BigDecimal.ONE, BetState.UNSETTLED),
                    new Bet("bet-3", "user-3", "event-2", "market-4", "winner-3", BigDecimal.valueOf(15), BetState.UNSETTLED),
                    new Bet("bet-4", "user-4", "event-1", "market-1", "winner-4", BigDecimal.valueOf(20), BetState.SETTLED)
            )),
            betSettlementCommandPublisher
    );

    @Nested
    class Process {
        @Test
        @DisplayName("publishes one canonical settlement command per unsettled bet for the matching event")
        void processPublishesOneCommandPerEligibleBet() {
            service.process(new EventOutcome("event-1", "Derby", "winner-9"));

            ArgumentCaptor<BetSettlementCommand> betSettlementCommandCaptor =
                    ArgumentCaptor.forClass(BetSettlementCommand.class);
            verify(betSettlementCommandPublisher, times(2)).publish(betSettlementCommandCaptor.capture());
            assertThat(betSettlementCommandCaptor.getAllValues())
                    .containsExactly(
                            new BetSettlementCommand("bet-1", "user-1", "event-1", "market-1", BigDecimal.TEN, "Derby"),
                            new BetSettlementCommand("bet-2", "user-2", "event-1", "market-1", BigDecimal.ONE, "Derby")
                    );
        }

        @Test
        @DisplayName("does not publish settlement work when no bets match the event")
        void processDoesNotPublishWhenNoBetsMatch() {
            service.process(new EventOutcome("event-99", "Friendly", "winner-11"));

            verifyNoInteractions(betSettlementCommandPublisher);
        }

        @Test
        @DisplayName("publishes each unsettled bet at most once under concurrent processing")
        void processPublishesOncePerBetUnderConcurrency() throws Exception {
            InMemoryBetRepository repository = new InMemoryBetRepository(List.of(
                    new Bet("bet-race", "user-7", "event-race", "market-race", "winner-x", BigDecimal.ONE, BetState.UNSETTLED)
            ));
            BetSettlementOrchestrator concurrentService = new BetSettlementOrchestrator(repository, betSettlementCommandPublisher);
            ExecutorService executor = Executors.newFixedThreadPool(16);
            CountDownLatch startLatch = new CountDownLatch(1);

            try {
                List<Callable<Void>> tasks = IntStream.range(0, 24)
                        .mapToObj(i -> (Callable<Void>) () -> {
                            startLatch.await();
                            concurrentService.process(new EventOutcome("event-race", "Race", "winner-x"));
                            return null;
                        })
                        .collect(toList());

                startLatch.countDown();
                executor.invokeAll(tasks);

                verify(betSettlementCommandPublisher, times(1)).publish(any(BetSettlementCommand.class));
                assertThat(repository.findById("bet-race")).get().extracting(Bet::state).isEqualTo(BetState.SETTLING);
            } finally {
                executor.shutdownNow();
            }
        }

        @Test
        @DisplayName("releases all claimed bets when the first settlement handoff fails")
        void processReleasesClaimsWhenFirstPublishFails() {
            InMemoryBetRepository repository = new InMemoryBetRepository(List.of(
                    new Bet("bet-1", "user-1", "event-1", "market-1", "winner-1", BigDecimal.TEN, BetState.UNSETTLED),
                    new Bet("bet-2", "user-2", "event-1", "market-1", "winner-2", BigDecimal.ONE, BetState.UNSETTLED)
            ));
            BetSettlementCommandPublisher failingPublisher = mock(BetSettlementCommandPublisher.class);
            BetSettlementOrchestrator failingService = new BetSettlementOrchestrator(repository, failingPublisher);
            doThrow(new IllegalStateException("publish failed")).when(failingPublisher).publish(any(BetSettlementCommand.class));

            org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class,
                    () -> failingService.process(new EventOutcome("event-1", "Derby", "winner-9")));

            assertThat(repository.findById("bet-1")).get().extracting(Bet::state).isEqualTo(BetState.UNSETTLED);
            assertThat(repository.findById("bet-2")).get().extracting(Bet::state).isEqualTo(BetState.UNSETTLED);
        }

        @Test
        @DisplayName("releases only the unpublished tail of claimed bets when a later handoff fails")
        void processReleasesOnlyUnpublishedTailWhenLaterPublishFails() {
            InMemoryBetRepository repository = new InMemoryBetRepository(List.of(
                    new Bet("bet-1", "user-1", "event-1", "market-1", "winner-1", BigDecimal.TEN, BetState.UNSETTLED),
                    new Bet("bet-2", "user-2", "event-1", "market-1", "winner-2", BigDecimal.ONE, BetState.UNSETTLED)
            ));
            BetSettlementCommandPublisher failingPublisher = mock(BetSettlementCommandPublisher.class);
            BetSettlementOrchestrator failingService = new BetSettlementOrchestrator(repository, failingPublisher);
            doThrow(new IllegalStateException("publish failed"))
                    .when(failingPublisher)
                    .publish(new BetSettlementCommand("bet-2", "user-2", "event-1", "market-1", BigDecimal.ONE, "Derby"));

            org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class,
                    () -> failingService.process(new EventOutcome("event-1", "Derby", "winner-9")));

            assertThat(repository.findById("bet-1")).get().extracting(Bet::state).isEqualTo(BetState.SETTLING);
            assertThat(repository.findById("bet-2")).get().extracting(Bet::state).isEqualTo(BetState.UNSETTLED);
        }
    }
}
