package nda.homework.api;

import com.fasterxml.jackson.databind.ObjectMapper;
import nda.homework.bet.Bet;
import nda.homework.bet.BetRepository;
import nda.homework.bet.BetState;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.web.servlet.MockMvc;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.http.MediaType.APPLICATION_JSON;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = {
        "spring.kafka.bootstrap-servers=",
        "spring.embedded.kafka.brokers=",
        "bet-settlement.kafka.listener.concurrency=1",
        "bet-settlement.kafka.groups.event-outcomes=self-contained-runtime-test"
})
@AutoConfigureMockMvc
@DirtiesContext
class SelfContainedRuntimeIntegrationTest {
    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private BetRepository betRepository;

    @Test
    @DisplayName("the application runs end to end without an externally managed Kafka broker")
    void postingAnOutcomeWorksWithEmbeddedRuntimeKafka() throws Exception {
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
    }
}
