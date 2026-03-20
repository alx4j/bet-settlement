package nda.homework.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Topic names used by messaging adapters.
 */
@ConfigurationProperties(prefix = "bet-settlement.topics")
public record KafkaTopicsProperties(
        String eventOutcomes,
        String betSettlements
) {
}
