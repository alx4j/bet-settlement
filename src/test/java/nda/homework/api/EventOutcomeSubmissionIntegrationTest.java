package nda.homework.api;

import com.fasterxml.jackson.databind.ObjectMapper;
import nda.homework.outcome.EventOutcome;
import org.awaitility.Awaitility;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

import java.time.Duration;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.http.MediaType.APPLICATION_JSON;
import static org.springframework.kafka.test.utils.KafkaTestUtils.getSingleRecord;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;

@SpringBootTest(properties = "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}")
@AutoConfigureMockMvc
@EmbeddedKafka(partitions = 1, topics = "event-outcomes", kraft = true)
class EventOutcomeSubmissionIntegrationTest {
    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafkaBroker;

    private Consumer<String, EventOutcome> consumer;

    @AfterEach
    void tearDown() {
        if (consumer != null) {
            consumer.close();
        }
    }

    @Test
    @DisplayName("posting a valid outcome publishes the canonical event outcome to Kafka")
    void postingAValidOutcomePublishesToKafka() throws Exception {
        consumer = createConsumer();

        MvcResult response = mockMvc.perform(post("/api/event-outcomes")
                        .contentType(APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(
                                new SubmitEventOutcomeRequest("event-42", "League final", "winner-11"))))
                .andExpect(status().isAccepted())
                .andExpect(header().exists("Location"))
                .andReturn();
        String location = response.getResponse().getHeader("Location");
        assertThat(location).isNotBlank().startsWith("http://localhost/api/event-outcomes/");

        EventOutcome eventOutcome = getSingleRecord(consumer, "event-outcomes", Duration.ofSeconds(10)).value();
        assertThat(eventOutcome).isEqualTo(new EventOutcome("event-42", "League final", "winner-11"));

        String submissionId = location.substring(location.lastIndexOf('/') + 1);
        Awaitility.await()
                .atMost(Duration.ofSeconds(10))
                .untilAsserted(() -> mockMvc.perform(get("/api/event-outcomes/{submissionId}", submissionId))
                        .andExpect(status().isOk())
                        .andExpect(jsonPath("$.status").value("PROCESSED"))
                        .andExpect(jsonPath("$.eventId").value("event-42")));
    }

    private Consumer<String, EventOutcome> createConsumer() {
        Map<String, Object> consumerProperties = KafkaTestUtils.consumerProps(
                "outcome-ingestion-test", "true", embeddedKafkaBroker);
        consumerProperties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        DefaultKafkaConsumerFactory<String, EventOutcome> consumerFactory =
                new DefaultKafkaConsumerFactory<>(
                        consumerProperties,
                        new StringDeserializer(),
                        new JsonDeserializer<>(EventOutcome.class, false)
                );
        Consumer<String, EventOutcome> createdConsumer = consumerFactory.createConsumer();
        embeddedKafkaBroker.consumeFromAnEmbeddedTopic(createdConsumer, "event-outcomes");
        return createdConsumer;
    }
}
