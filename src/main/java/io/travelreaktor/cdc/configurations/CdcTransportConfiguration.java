package io.travelreaktor.cdc.configurations;

import io.travelreaktor.cdc.consumers.CdcConsumer;
import io.travelreaktor.cdc.consumers.KafkaCdcConsumer;
import io.travelreaktor.cdc.consumers.RedisCdcConsumer;
import io.travelreaktor.cdc.lifecycle.DirectCdcProcessor;
import io.travelreaktor.cdc.producers.CdcProducer;
import io.travelreaktor.cdc.producers.KafkaCdcProducer;
import io.travelreaktor.cdc.producers.RedisCdcProducer;
import io.travelreaktor.cdc.services.CdcEventHandler;
import io.travelreaktor.cdc.services.DenormalizingHandler;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.List;
import java.util.Set;

@Slf4j
@Configuration
public class CdcTransportConfiguration {

    private static final Set<String> VALID_TRANSPORTS = Set.of("direct", "redis", "kafka");

    private final CdcProperties cdcProperties;

    public CdcTransportConfiguration(CdcProperties cdcProperties) {
        if (!VALID_TRANSPORTS.contains(cdcProperties.transport())) {
            throw new IllegalArgumentException(
                    "Invalid cdc.transport value: '" + cdcProperties.transport()
                    + "'. Must be one of: " + VALID_TRANSPORTS);
        }
        this.cdcProperties = cdcProperties;
    }

    @Bean
    @ConditionalOnProperty(name = "cdc.transport", havingValue = "direct", matchIfMissing = true)
    public DirectCdcProcessor directCdcProcessor(
            io.debezium.config.Configuration config,
            List<CdcEventHandler> handlers,
            List<DenormalizingHandler> denormalizingHandlers) {
        log.info("Using direct CDC transport");
        return new DirectCdcProcessor(
                config, handlers, denormalizingHandlers,
                cdcProperties.dropOnSnapshot(), cdcProperties.idleTimeoutSeconds());
    }

    @Bean
    @ConditionalOnProperty(name = "cdc.transport", havingValue = "redis")
    public CdcProducer redisCdcProducer(
            io.debezium.config.Configuration config,
            StringRedisTemplate redisTemplate,
            @org.springframework.beans.factory.annotation.Value("${redis.stream.name}") String streamName,
            @org.springframework.beans.factory.annotation.Value("${redis.stream.trim-max:5000}") long trimMax) {
        log.info("Using Redis CDC transport");
        return new RedisCdcProducer(config, redisTemplate, streamName, trimMax);
    }

    @Bean
    @ConditionalOnProperty(name = "cdc.transport", havingValue = "kafka")
    public CdcProducer kafkaCdcProducer(io.debezium.config.Configuration config) {
        log.info("Using Kafka CDC transport");
        return new KafkaCdcProducer(config,
                cdcProperties.kafkaBootstrapServers(), cdcProperties.topic());
    }

    @Bean
    @ConditionalOnProperty(name = "cdc.transport", havingValue = "redis")
    public CdcConsumer redisCdcConsumer(
            StringRedisTemplate redisTemplate,
            RedisConnectionFactory connectionFactory,
            @org.springframework.beans.factory.annotation.Value("${redis.stream.name}") String streamName,
            @org.springframework.beans.factory.annotation.Value("${redis.consumer.group}") String consumerGroup,
            @org.springframework.beans.factory.annotation.Value("${redis.consumer.name}") String consumerName) {
        return new RedisCdcConsumer(redisTemplate, connectionFactory, streamName, consumerGroup, consumerName);
    }

    @Bean
    @ConditionalOnProperty(name = "cdc.transport", havingValue = "kafka")
    public CdcConsumer kafkaCdcConsumer() {
        return new KafkaCdcConsumer(
                cdcProperties.kafkaBootstrapServers(), cdcProperties.topic(), cdcProperties.kafkaConsumerGroup());
    }
}
