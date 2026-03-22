package nda.homework.config.kafka;

import nda.homework.outcome.submission.MissingSubmissionIdHeaderException;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DefaultErrorHandler;

/**
 * Shared Kafka listener error-handling rules for malformed or unprocessable records.
 */
@Configuration
public class KafkaListenerErrorHandlingConfig {
    /**
     * Skips malformed outcome records that cannot be correlated to a tracked submission.
     */
    @Bean
    public CommonErrorHandler kafkaListenerErrorHandler() {
        DefaultErrorHandler errorHandler = new DefaultErrorHandler();
        errorHandler.addNotRetryableExceptions(MissingSubmissionIdHeaderException.class);
        return errorHandler;
    }
}
