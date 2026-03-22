package nda.homework.api;

import nda.homework.outcome.kafka.EventOutcomePublishException;
import nda.homework.outcome.submission.EventOutcomeSubmissionNotFoundException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.validation.FieldError;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.util.List;

/**
 * Central HTTP error mapping for the bet settlment API.
 */
@RestControllerAdvice
public class ApiExceptionHandler {
    private static final Logger log = LoggerFactory.getLogger(ApiExceptionHandler.class);

    /**
     * Maps bean validation failures into a stable client error response.
     */
    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<ApiErrorResponse> handleValidationFailure(MethodArgumentNotValidException exception) {
        List<String> details = exception.getBindingResult().getFieldErrors().stream()
                .map(FieldError::getDefaultMessage)
                .toList();
        log.debug("Rejected event outcome request because validation failed. details={}", details);
        return ResponseEntity.badRequest()
                .body(new ApiErrorResponse("validation_failed", "Request validation failed", details));
    }

    /**
     * Maps malformed JSON payloads into a stable client error response.
     */
    @ExceptionHandler(HttpMessageNotReadableException.class)
    public ResponseEntity<ApiErrorResponse> handleUnreadablePayload(HttpMessageNotReadableException exception) {
        log.warn("Rejected event outcome request because JSON was malformed.");
        return ResponseEntity.badRequest()
                .body(new ApiErrorResponse(
                        "invalid_json",
                        "Malformed JSON request body",
                        List.of("The request body must be valid JSON.")
                ));
    }

    /**
     * Maps transport publish failures into a retryable server error response.
     */
    @ExceptionHandler(EventOutcomePublishException.class)
    public ResponseEntity<ApiErrorResponse> handlePublishFailure(EventOutcomePublishException exception) {
        log.warn("Event outcome publish failed before asynchronous processing was accepted. message={}",
                exception.getMessage(), exception);
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .body(new ApiErrorResponse(
                        "publish_failed",
                        exception.getMessage(),
                        List.of("The event outcome was not accepted for asynchronous processing.")
                ));
    }

    /**
     * Maps unknown outcome submission lookups into a stable client-not-found error response.
     */
    @ExceptionHandler(EventOutcomeSubmissionNotFoundException.class)
    public ResponseEntity<ApiErrorResponse> handleSubmissionNotFound(EventOutcomeSubmissionNotFoundException exception) {
        log.warn("Unknown outcome submission was requested. submissionId={}", exception.submissionId());
        return ResponseEntity.status(HttpStatus.NOT_FOUND)
                .body(new ApiErrorResponse(
                        "submission_not_found",
                        "Submission not found",
                        List.of("No outcome submission exists for id " + exception.submissionId())
                ));
    }

    /**
     * Maps unexpected application failures into a stable server error response.
     */
    @ExceptionHandler(Exception.class)
    public ResponseEntity<ApiErrorResponse> handleUnexpectedFailure(Exception exception) {
        log.error("Unexpected server error while handling event outcome request.", exception);
        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                .body(new ApiErrorResponse(
                        "internal_error",
                        "Unexpected server error",
                        List.of("The request could not be processed due to an unexpected server error.")
                ));
    }
}
