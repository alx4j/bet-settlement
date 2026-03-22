package nda.homework.bet.persistence;

import nda.homework.bet.Bet;
import nda.homework.bet.BetRepository;
import nda.homework.bet.BetSettlementResult;
import nda.homework.bet.BetState;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.util.Collection;
import java.util.List;
import java.util.Optional;

/**
 * Spring Data JPA-backed implementation of the domain bet repository.
 */
@Repository
public class BetRepositoryJpaAdapter implements BetRepository {
    private static final List<BetState> SETTLEABLE_STATES = List.of(BetState.UNSETTLED, BetState.SETTLING);

    private final BetJpaRepository repository;
    private final BetEntityMapper betEntityMapper;

    public BetRepositoryJpaAdapter(BetJpaRepository repository, BetEntityMapper betEntityMapper) {
        this.repository = repository;
        this.betEntityMapper = betEntityMapper;
    }

    @Override
    @Transactional(readOnly = true)
    public List<Bet> findUnsettledByEventId(String eventId) {
        return repository.findByEventIdAndStateOrderByBetIdAsc(eventId, BetState.UNSETTLED).stream()
                .map(betEntityMapper::toDomain)
                .toList();
    }

    @Override
    @Transactional
    public List<Bet> claimUnsettledByEventId(String eventId) {
        return repository.findByEventIdAndStateOrderByBetIdAsc(eventId, BetState.UNSETTLED).stream()
                .map(betEntityMapper::toDomain)
                .filter(domain -> repository.updateState(domain.betId(), BetState.UNSETTLED, BetState.SETTLING) == 1)
                .map(this::toStateSettling)
                .toList();
    }

    @Override
    @Transactional(readOnly = true)
    public Optional<Bet> findById(String betId) {
        return repository.findById(betId).map(betEntityMapper::toDomain);
    }

    @Override
    @Transactional
    public BetSettlementResult settle(String betId) {
        if (repository.updateStateIn(betId, SETTLEABLE_STATES, BetState.SETTLED) == 1) {
            return BetSettlementResult.UPDATED;
        }

        return findById(betId)
                .filter(bet -> bet.state() == BetState.SETTLED)
                .map(bet -> BetSettlementResult.ALREADY_SETTLED)
                .orElse(BetSettlementResult.NOT_FOUND);
    }

    @Override
    @Transactional
    public boolean releaseClaim(String betId) {
        return repository.updateState(betId, BetState.SETTLING, BetState.UNSETTLED) == 1;
    }

    @Override
    @Transactional(readOnly = true)
    public Collection<Bet> findAll() {
        return repository.findAll().stream()
                .map(betEntityMapper::toDomain)
                .toList();
    }

    private Bet toStateSettling(Bet bet) {
        return new Bet(
                bet.betId(),
                bet.userId(),
                bet.eventId(),
                bet.eventMarketId(),
                bet.eventWinnerId(),
                bet.betAmount(),
                BetState.SETTLING
        );
    }
}
