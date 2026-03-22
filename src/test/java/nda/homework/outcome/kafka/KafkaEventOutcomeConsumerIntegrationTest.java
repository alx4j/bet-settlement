package nda.homework.outcome.kafka;

import nda.homework.bet.Bet;
import nda.homework.bet.BetRepository;
import nda.homework.bet.BetState;
import nda.homework.outcome.EventOutcome;
import org.apache.kafka.clients.producer.ProducerRecord;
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
import java.nio.charset.StandardCharsets;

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
        sendOutcome("submission-1", new EventOutcome("event-1", "Derby", "winner-9"));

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

        sendOutcome("submission-1", duplicateOutcome);
        sendOutcome("submission-2", duplicateOutcome);

        Awaitility.await()
                .atMost(Duration.ofSeconds(10))
                .untilAsserted(() -> {
                    assertThat(betRepository.findById("bet-1")).get().extracting(Bet::state).isEqualTo(BetState.SETTLED);
                    assertThat(betRepository.findById("bet-2")).get().extracting(Bet::state).isEqualTo(BetState.SETTLED);
                    assertThat(betRepository.findById("bet-4")).get().extracting(Bet::state).isEqualTo(BetState.SETTLED);
                });
    }

    private void sendOutcome(String submissionId, EventOutcome eventOutcome) {
        ProducerRecord<String, EventOutcome> record =
                new ProducerRecord<>("event-outcomes", eventOutcome.eventId(), eventOutcome);
        record.headers().add(EventOutcomeProducer.SUBMISSION_ID_HEADER, submissionId.getBytes(StandardCharsets.UTF_8));
        kafkaTemplate.send(record).join();
    }
}
