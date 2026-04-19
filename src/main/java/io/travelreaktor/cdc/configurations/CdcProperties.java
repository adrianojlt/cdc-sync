package io.travelreaktor.cdc.configurations;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "cdc")
public record CdcProperties(
    String transport,
    String topic,
    boolean dropOnSnapshot,
    long idleTimeoutSeconds,
    String kafkaBootstrapServers,
    String kafkaConsumerGroup
) {
    public CdcProperties {
        if (transport == null) {
            transport = "direct";
        }
        if (topic == null) {
            topic = "cdc-events";
        }
        if (idleTimeoutSeconds == 0) {
            idleTimeoutSeconds = 30;
        }
        if (kafkaBootstrapServers == null) {
            kafkaBootstrapServers = "localhost:9092";
        }
        if (kafkaConsumerGroup == null) {
            kafkaConsumerGroup = "cdc-consumer-group";
        }
    }
}
