package nda.homework.config.kafka;

import nda.homework.outcome.EventOutcome;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

import java.util.HashMap;
import java.util.Map;

/**
 * Starts an embedded Kafka broker for the executable homework app when no external broker is configured.
 */
@Configuration
@ConditionalOnExpression("'${spring.kafka.bootstrap-servers:}' == ''")
public class EmbeddedKafkaRuntimeConfig {
    private static final Logger log = LoggerFactory.getLogger(EmbeddedKafkaRuntimeConfig.class);

    /**
     * Embedded single-broker Kafka used to keep the application self-contained for the assignment runtime.
     */
    @Bean
    public EmbeddedKafkaBroker embeddedKafkaBroker(KafkaTopicsProperties topicsProperties) {
        EmbeddedKafkaKraftBroker broker = new EmbeddedKafkaKraftBroker(1, 1, topicsProperties.eventOutcomes());
        broker.brokerListProperty("spring.kafka.bootstrap-servers");
        log.info("Starting embedded Kafka broker for local runtime.");
        return broker;
    }

    /**
     * Admin client wired to the embedded Kafka broker.
     */
    @Bean
    public KafkaAdmin kafkaAdmin(EmbeddedKafkaBroker embeddedKafkaBroker) {
        Map<String, Object> properties = new HashMap<>();
        properties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedKafkaBroker.getBrokersAsString());
        return new KafkaAdmin(properties);
    }

    /**
     * Producer factory for event outcome publishing against the embedded Kafka broker.
     */
    @Bean
    public ProducerFactory<String, EventOutcome> producerFactory(EmbeddedKafkaBroker embeddedKafkaBroker) {
        Map<String, Object> properties = new HashMap<>();
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedKafkaBroker.getBrokersAsString());
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        return new DefaultKafkaProducerFactory<>(properties);
    }

    /**
     * Kafka template for event outcome publishing against the embedded Kafka broker.
     */
    @Bean
    public KafkaTemplate<String, EventOutcome> kafkaTemplate(ProducerFactory<String, EventOutcome> producerFactory) {
        return new KafkaTemplate<>(producerFactory);
    }

    /**
     * Consumer factory for event outcome handling against the embedded Kafka broker.
     */
    @Bean
    public ConsumerFactory<String, EventOutcome> consumerFactory(EmbeddedKafkaBroker embeddedKafkaBroker) {
        Map<String, Object> properties = new HashMap<>();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedKafkaBroker.getBrokersAsString());
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        properties.put(JsonDeserializer.TRUSTED_PACKAGES, "nda.homework.outcome");
        return new DefaultKafkaConsumerFactory<>(
                properties,
                new StringDeserializer(),
                new JsonDeserializer<>(EventOutcome.class, false)
        );
    }

    /**
     * Default listener container factory used by @KafkaListener when running against the embedded broker.
     */
    @Bean(name = "kafkaListenerContainerFactory")
    public ConcurrentKafkaListenerContainerFactory<String, EventOutcome> kafkaListenerContainerFactory(
            ConsumerFactory<String, EventOutcome> consumerFactory,
            CommonErrorHandler kafkaListenerErrorHandler) {
        ConcurrentKafkaListenerContainerFactory<String, EventOutcome> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.setCommonErrorHandler(kafkaListenerErrorHandler);
        return factory;
    }
}
