package nda.homework.bet;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Test-only in-memory bet repository used for fast service and concurrency tests.
 */
public class InMemoryBetRepository implements BetRepository {
    private final Map<String, Bet> betsById;
    private final Map<String, ConcurrentSkipListSet<String>> unsettledBetIdsByEvent;

    public InMemoryBetRepository(List<Bet> seedBets) {
        this.betsById = new ConcurrentHashMap<>(seedBets.stream()
                .collect(java.util.stream.Collectors.toMap(Bet::betId, bet -> bet, (left, right) -> left)));
        this.unsettledBetIdsByEvent = new ConcurrentHashMap<>();
        seedBets.forEach(this::indexUnsettledBet);
    }

    @Override
    public List<Bet> findUnsettledByEventId(String eventId) {
        ConcurrentSkipListSet<String> unsettledBetIds = unsettledBetIdsByEvent.get(eventId);
        if (unsettledBetIds == null) {
            return List.of();
        }
        return List.copyOf(unsettledBetIds).stream()
                .map(betsById::get)
                .filter(bet -> bet != null && bet.state() == BetState.UNSETTLED)
                .toList();
    }

    @Override
    public List<Bet> claimUnsettledByEventId(String eventId) {
        List<Bet> claimedBets = new ArrayList<>();
        ConcurrentSkipListSet<String> unsettledBetIds = unsettledBetIdsByEvent.get(eventId);
        if (unsettledBetIds == null) {
            return List.of();
        }
        for (String betId : new ArrayList<>(unsettledBetIds)) {
            AtomicReference<Bet> claimedBet = new AtomicReference<>();
            betsById.computeIfPresent(betId, (ignoredBetId, currentBet) -> {
                if (currentBet.state() != BetState.UNSETTLED || !currentBet.eventId().equals(eventId)) {
                    return currentBet;
                }
                Bet updatedBet = withState(currentBet, BetState.SETTLING);
                claimedBet.set(updatedBet);
                return updatedBet;
            });
            if (claimedBet.get() != null) {
                removeUnsettledIndex(eventId, betId);
                claimedBets.add(claimedBet.get());
            } else {
                removeUnsettledIndex(eventId, betId);
            }
        }
        return claimedBets;
    }

    @Override
    public Optional<Bet> findById(String betId) {
        return Optional.ofNullable(betsById.get(betId));
    }

    @Override
    public BetSettlementResult settle(String betId) {
        AtomicReference<BetSettlementResult> result = new AtomicReference<>(BetSettlementResult.NOT_FOUND);
        betsById.compute(betId, (id, currentBet) -> {
            if (currentBet == null) {
                return null;
            }
            if (currentBet.state() == BetState.SETTLED) {
                result.set(BetSettlementResult.ALREADY_SETTLED);
                return currentBet;
            }
            if (currentBet.state() == BetState.UNSETTLED || currentBet.state() == BetState.SETTLING) {
                removeUnsettledIndex(currentBet.eventId(), betId);
            }
            result.set(BetSettlementResult.UPDATED);
            return withState(currentBet, BetState.SETTLED);
        });
        return result.get();
    }

    @Override
    public boolean releaseClaim(String betId) {
        AtomicBoolean released = new AtomicBoolean(false);
        betsById.computeIfPresent(betId, (id, currentBet) -> {
            if (currentBet.state() != BetState.SETTLING) {
                return currentBet;
            }
            released.set(true);
            Bet unsettledBet = withState(currentBet, BetState.UNSETTLED);
            indexUnsettledBet(unsettledBet);
            return unsettledBet;
        });
        return released.get();
    }

    @Override
    public Collection<Bet> findAll() {
        return List.copyOf(betsById.values());
    }

    private void indexUnsettledBet(Bet bet) {
        if (bet.state() != BetState.UNSETTLED) {
            return;
        }
        unsettledBetIdsByEvent
                .computeIfAbsent(bet.eventId(), eventId -> new ConcurrentSkipListSet<>())
                .add(bet.betId());
    }

    private void removeUnsettledIndex(String eventId, String betId) {
        unsettledBetIdsByEvent.compute(eventId, (ignoredEventId, betIds) -> {
            if (betIds == null) {
                return null;
            }
            betIds.remove(betId);
            return betIds.isEmpty() ? null : betIds;
        });
    }

    private Bet withState(Bet bet, BetState state) {
        return new Bet(
                bet.betId(),
                bet.userId(),
                bet.eventId(),
                bet.eventMarketId(),
                bet.eventWinnerId(),
                bet.betAmount(),
                state
        );
    }
}
