package nda.homework.api;

import com.fasterxml.jackson.databind.ObjectMapper;
import nda.homework.outcome.EventOutcome;
import nda.homework.outcome.kafka.EventOutcomePublishException;
import nda.homework.outcome.submission.EventOutcomeSubmission;
import nda.homework.outcome.submission.EventOutcomeSubmissionStatus;
import nda.homework.outcome.submission.EventOutcomeSubmissionService;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.verify;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;

@WebMvcTest(EventOutcomeApi.class)
@Import(EventOutcomeRequestMapperImpl.class)
class EventOutcomeApiWebTest {
    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @MockitoBean
    private EventOutcomeSubmissionService eventOutcomeSubmissionService;

    @Nested
    class SubmitOutcome {
        @Test
        @DisplayName("accepts a valid payload and delegates the canonical event outcome")
        void submitOutcomeAcceptsValidRequest() throws Exception {
            SubmitEventOutcomeRequest request = new SubmitEventOutcomeRequest("event-1", "Derby", "winner-9");
            when(eventOutcomeSubmissionService.publish(any(EventOutcome.class)))
                    .thenReturn(new EventOutcomeSubmission("submission-1", "event-1", EventOutcomeSubmissionStatus.PENDING));

            mockMvc.perform(post("/api/event-outcomes")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(request)))
                    .andExpect(status().isAccepted())
                    .andExpect(jsonPath("$.status").value("PENDING"))
                    .andExpect(jsonPath("$.eventId").value("event-1"))
                    .andExpect(jsonPath("$.submissionId").value("submission-1"))
                    .andExpect(header().string("Location", "http://localhost/api/event-outcomes/submission-1"));

            ArgumentCaptor<EventOutcome> eventOutcomeCaptor = ArgumentCaptor.forClass(EventOutcome.class);
            verify(eventOutcomeSubmissionService).publish(eventOutcomeCaptor.capture());
            assertThat(eventOutcomeCaptor.getValue()).isEqualTo(new EventOutcome("event-1", "Derby", "winner-9"));
        }

        @Test
        @DisplayName("rejects a payload with all required fields missing")
        void submitOutcomeRejectsMissingFields() throws Exception {
            SubmitEventOutcomeRequest request = new SubmitEventOutcomeRequest("", "", "");

            mockMvc.perform(post("/api/event-outcomes")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(request)))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.code").value("validation_failed"))
                    .andExpect(jsonPath("$.details.length()").value(3));
        }

        @ParameterizedTest(name = "{index}: {1}")
        @MethodSource("nda.homework.api.EventOutcomeApiWebTest#invalidSubmissionRequests")
        @DisplayName("rejects individual null, blank, or whitespace-only required fields")
        void submitOutcomeRejectsInvalidSingleField(SubmitEventOutcomeRequest request, String expectedDetail) throws Exception {
            mockMvc.perform(post("/api/event-outcomes")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(request)))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.code").value("validation_failed"))
                    .andExpect(jsonPath("$.details.length()").value(1))
                    .andExpect(jsonPath("$.details[0]").value(expectedDetail));
        }

        @Test
        @DisplayName("rejects malformed JSON with a stable client error")
        void submitOutcomeRejectsMalformedJson() throws Exception {
            mockMvc.perform(post("/api/event-outcomes")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"eventId\":"))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.code").value("invalid_json"))
                    .andExpect(jsonPath("$.details[0]").value("The request body must be valid JSON."));
        }

        @Test
        @DisplayName("returns service unavailable when publish fails synchronously")
        void submitOutcomeReturnsServiceUnavailableWhenPublishFails() throws Exception {
            SubmitEventOutcomeRequest request = new SubmitEventOutcomeRequest("event-1", "Derby", "winner-9");
            doThrow(new EventOutcomePublishException("Failed to publish event outcome", new IllegalStateException("boom")))
                    .when(eventOutcomeSubmissionService)
                    .publish(new EventOutcome("event-1", "Derby", "winner-9"));

            mockMvc.perform(post("/api/event-outcomes")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(request)))
                    .andExpect(status().isServiceUnavailable())
                    .andExpect(jsonPath("$.code").value("publish_failed"));
        }

        @Test
        @DisplayName("returns a stable server error when an unexpected exception escapes")
        void submitOutcomeReturnsInternalErrorForUnexpectedFailure() throws Exception {
            SubmitEventOutcomeRequest request = new SubmitEventOutcomeRequest("event-1", "Derby", "winner-9");
            doThrow(new IllegalStateException("boom"))
                    .when(eventOutcomeSubmissionService)
                    .publish(any(EventOutcome.class));

            mockMvc.perform(post("/api/event-outcomes")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(request)))
                    .andExpect(status().isInternalServerError())
                    .andExpect(jsonPath("$.code").value("internal_error"));
        }
    }

    @Nested
    class SubmissionStatus {
        @Test
        @DisplayName("returns status for an existing submission")
        void returnsStatusForExistingSubmission() throws Exception {
            when(eventOutcomeSubmissionService.getSubmission("submission-1"))
                    .thenReturn(new EventOutcomeSubmission("submission-1", "event-1", EventOutcomeSubmissionStatus.PROCESSED));

            mockMvc.perform(get("/api/event-outcomes/submission-1"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.status").value("PROCESSED"))
                    .andExpect(jsonPath("$.eventId").value("event-1"))
                    .andExpect(jsonPath("$.submissionId").value("submission-1"));
        }

        @Test
        @DisplayName("returns not found for an unknown submission")
        void returnsNotFoundForUnknownSubmission() throws Exception {
            when(eventOutcomeSubmissionService.getSubmission("missing"))
                    .thenThrow(new nda.homework.outcome.submission.EventOutcomeSubmissionNotFoundException("missing"));

            mockMvc.perform(get("/api/event-outcomes/missing"))
                    .andExpect(status().isNotFound())
                    .andExpect(jsonPath("$.code").value("submission_not_found"));
        }
    }

    private static Stream<Arguments> invalidSubmissionRequests() {
        return Stream.of(
                Arguments.of(new SubmitEventOutcomeRequest(null, "Derby", "winner-9"), "event id is required"),
                Arguments.of(new SubmitEventOutcomeRequest("event-1", " ", "winner-9"), "event name is required"),
                Arguments.of(new SubmitEventOutcomeRequest("event-1", "Derby", null), "event winner id is required")
        );
    }
}
