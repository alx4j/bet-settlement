package nda.homework.outcome;

import nda.homework.bet.Bet;
import nda.homework.bet.BetRepository;
import nda.homework.bet.BetState;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.ContainerTestUtils;
import org.springframework.test.annotation.DirtiesContext;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "bet-settlement.kafka.listener.concurrency=1"
})
@EmbeddedKafka(partitions = 1, topics = "event-outcomes", kraft = true)
@DirtiesContext
class KafkaEventOutcomeConsumerIntegrationTest {
    @Autowired
    private KafkaTemplate<String, EventOutcome> kafkaTemplate;

    @Autowired
    private BetRepository betRepository;

    @Autowired
    private KafkaListenerEndpointRegistry kafkaListenerEndpointRegistry;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafkaBroker;

    @BeforeEach
    void waitForKafkaListenerAssignment() {
        kafkaListenerEndpointRegistry.getListenerContainers()
                .forEach(container -> ContainerTestUtils.waitForAssignment(
                        container, embeddedKafkaBroker.getPartitionsPerTopic()));
    }

    @Test
    @DisplayName("consuming an event outcome settles the matching unsettled bets")
    void consumingAnOutcomeSettlesMatchingBets() {
        kafkaTemplate.send("event-outcomes", "event-1", new EventOutcome("event-1", "Derby", "winner-9")).join();

        Awaitility.await()
                .atMost(Duration.ofSeconds(10))
                .untilAsserted(() -> {
                    assertThat(betRepository.findById("bet-1")).get().extracting(Bet::state).isEqualTo(BetState.SETTLED);
                    assertThat(betRepository.findById("bet-2")).get().extracting(Bet::state).isEqualTo(BetState.SETTLED);
                });

        assertThat(betRepository.findById("bet-3")).get().extracting(Bet::state).isEqualTo(BetState.UNSETTLED);
    }

    @Test
    @DisplayName("consuming the same outcome repeatedly leaves already finalised bets stable")
    void consumingDuplicateOutcomeDoesNotRepublishSettledBets() {
        EventOutcome duplicateOutcome = new EventOutcome("event-1", "Derby", "winner-9");

        kafkaTemplate.send("event-outcomes", "event-1", duplicateOutcome).join();
        kafkaTemplate.send("event-outcomes", "event-1", duplicateOutcome).join();

        Awaitility.await()
                .atMost(Duration.ofSeconds(10))
                .untilAsserted(() -> {
                    assertThat(betRepository.findById("bet-1")).get().extracting(Bet::state).isEqualTo(BetState.SETTLED);
                    assertThat(betRepository.findById("bet-2")).get().extracting(Bet::state).isEqualTo(BetState.SETTLED);
                    assertThat(betRepository.findById("bet-4")).get().extracting(Bet::state).isEqualTo(BetState.SETTLED);
                });
    }
}
