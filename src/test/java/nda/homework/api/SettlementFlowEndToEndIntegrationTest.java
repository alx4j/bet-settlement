package nda.homework.api;

import nda.homework.bet.Bet;
import nda.homework.bet.BetRepository;
import nda.homework.bet.BetState;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.web.servlet.MockMvc;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.http.MediaType.APPLICATION_JSON;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}")
@AutoConfigureMockMvc
@EmbeddedKafka(partitions = 1, topics = "event-outcomes", kraft = true)
@DirtiesContext
class SettlementFlowEndToEndIntegrationTest {
    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private BetRepository betRepository;

    @Test
    @DisplayName("posting an outcome drives the default mocked-producer flow through Kafka, matching, settlement handoff, and final bet updates")
    void postingAnOutcomeSettlesMatchingUnsettledBets() throws Exception {
        mockMvc.perform(post("/api/event-outcomes")
                        .contentType(APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(
                                new SubmitEventOutcomeRequest("event-1", "Derby", "winner-9"))))
                .andExpect(status().isAccepted());

        Awaitility.await()
                .atMost(Duration.ofSeconds(10))
                .untilAsserted(() -> {
                    assertThat(betRepository.findById("bet-1")).get().extracting(Bet::state).isEqualTo(BetState.SETTLED);
                    assertThat(betRepository.findById("bet-2")).get().extracting(Bet::state).isEqualTo(BetState.SETTLED);
                });

        assertThat(betRepository.findById("bet-3")).get().extracting(Bet::state).isEqualTo(BetState.UNSETTLED);
    }

    @Test
    @DisplayName("posting the same outcome twice leaves already settled bets stable")
    void postingTheSameOutcomeTwiceKeepsSettledBetsStable() throws Exception {
        SubmitEventOutcomeRequest request = new SubmitEventOutcomeRequest("event-1", "Derby", "winner-9");

        mockMvc.perform(post("/api/event-outcomes")
                        .contentType(APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isAccepted());
        mockMvc.perform(post("/api/event-outcomes")
                        .contentType(APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isAccepted());

        Awaitility.await()
                .atMost(Duration.ofSeconds(10))
                .untilAsserted(() -> {
                    assertThat(betRepository.findById("bet-1")).get().extracting(Bet::state).isEqualTo(BetState.SETTLED);
                    assertThat(betRepository.findById("bet-2")).get().extracting(Bet::state).isEqualTo(BetState.SETTLED);
                    assertThat(betRepository.findById("bet-4")).get().extracting(Bet::state).isEqualTo(BetState.SETTLED);
                });
    }
}
