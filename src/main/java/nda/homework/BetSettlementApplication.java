package nda.homework;

import nda.homework.config.kafka.KafkaTopicsProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

/**
 * Entry point for the bet settlement service.
 */
@SpringBootApplication
@EnableConfigurationProperties(KafkaTopicsProperties.class)
public class BetSettlementApplication {
    public static void main(String[] args) {
        SpringApplication.run(BetSettlementApplication.class, args);
    }
}
