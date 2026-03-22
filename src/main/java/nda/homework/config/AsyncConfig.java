package nda.homework.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableAsync;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import java.util.concurrent.Executor;
import java.util.concurrent.ThreadPoolExecutor;

/**
 * Threading configuration for non-blocking in-process handoff work.
 */
@Configuration
@EnableAsync
public class AsyncConfig {
    /**
     * Executor used by {@code InProcessBetSettlementConsumer} to process settlement handoff work asynchronously.
     */
    @Bean(name = "settlementHandoffExecutor")
    public Executor settlementHandoffExecutor() {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(2);
        executor.setMaxPoolSize(8);
        executor.setQueueCapacity(1_000);
        executor.setThreadNamePrefix("settlement-handoff-");
        executor.initialize();
        return executor;
    }

    /**
     * Executor used for asynchronous submission-status persistence after Kafka publish completion.
     */
    @Bean(name = "submissionStatusExecutor")
    public Executor submissionStatusExecutor() {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(2);
        executor.setMaxPoolSize(4);
        executor.setQueueCapacity(1_000);
        executor.setThreadNamePrefix("submission-status-");
        executor.setRejectedExecutionHandler(new ThreadPoolExecutor.CallerRunsPolicy());
        executor.initialize();
        return executor;
    }
}
