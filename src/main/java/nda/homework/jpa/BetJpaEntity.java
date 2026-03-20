package nda.homework.jpa;

import nda.homework.bet.BetState;
import jakarta.persistence.*;

import java.math.BigDecimal;

/**
 * JPA persistence model for one stored bet.
 */
@Entity
@Table(name = "bets")
public class BetJpaEntity {
    @Id
    @Column(name = "bet_id", nullable = false, length = 64)
    private String betId;

    @Column(name = "user_id", nullable = false, length = 64)
    private String userId;

    @Column(name = "event_id", nullable = false, length = 64)
    private String eventId;

    @Column(name = "event_market_id", nullable = false, length = 64)
    private String eventMarketId;

    @Column(name = "event_winner_id", nullable = false, length = 64)
    private String eventWinnerId;

    @Column(name = "bet_amount", nullable = false, precision = 19, scale = 2)
    private BigDecimal betAmount;

    @Enumerated(EnumType.STRING)
    @Column(name = "state", nullable = false, length = 16)
    private BetState state;

    protected BetJpaEntity() {
    }

    public BetJpaEntity(String betId,
                        String userId,
                        String eventId,
                        String eventMarketId,
                        String eventWinnerId,
                        BigDecimal betAmount,
                        BetState state) {
        this.betId = betId;
        this.userId = userId;
        this.eventId = eventId;
        this.eventMarketId = eventMarketId;
        this.eventWinnerId = eventWinnerId;
        this.betAmount = betAmount;
        this.state = state;
    }

    public String getBetId() {
        return betId;
    }

    public void setBetId(String betId) {
        this.betId = betId;
    }

    public String getUserId() {
        return userId;
    }

    public void setUserId(String userId) {
        this.userId = userId;
    }

    public String getEventId() {
        return eventId;
    }

    public void setEventId(String eventId) {
        this.eventId = eventId;
    }

    public String getEventMarketId() {
        return eventMarketId;
    }

    public void setEventMarketId(String eventMarketId) {
        this.eventMarketId = eventMarketId;
    }

    public String getEventWinnerId() {
        return eventWinnerId;
    }

    public void setEventWinnerId(String eventWinnerId) {
        this.eventWinnerId = eventWinnerId;
    }

    public BigDecimal getBetAmount() {
        return betAmount;
    }

    public void setBetAmount(BigDecimal betAmount) {
        this.betAmount = betAmount;
    }

    public BetState getState() {
        return state;
    }

    public void setState(BetState state) {
        this.state = state;
    }
}
