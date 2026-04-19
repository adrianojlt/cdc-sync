package io.travelreaktor.cdc.consumers;

import io.travelreaktor.cdc.models.CdcEvent;
import io.travelreaktor.cdc.models.FieldName;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.data.redis.RedisSystemException;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.connection.stream.*;
import org.springframework.data.redis.core.StreamOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.stream.StreamMessageListenerContainer;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

@Slf4j
public class RedisCdcConsumer implements CdcConsumer, DisposableBean {

    private final String streamName;
    private final String consumerName;
    private final String consumerGroup;

    private final StringRedisTemplate redisTemplate;
    private final RedisConnectionFactory connectionFactory;
    private final StreamOperations<String, String, String> streamOps;

    private StreamMessageListenerContainer<String, MapRecord<String, String, String>> listenerContainer;
    private volatile boolean destroyed = false;
    private final AtomicReference<Consumer<CdcEvent>> eventHandler = new AtomicReference<>();

    public RedisCdcConsumer(
            StringRedisTemplate redisTemplate,
            RedisConnectionFactory connectionFactory,
            String streamName,
            String consumerGroup,
            String consumerName) {

        this.streamOps = redisTemplate.opsForStream();
        this.streamName = streamName;
        this.redisTemplate = redisTemplate;
        this.consumerGroup = consumerGroup;
        this.consumerName = consumerName;
        this.connectionFactory = connectionFactory;
    }

    @Override
    public void start() {
        ensureStreamAndConsumerGroupExist();
        consumeMessages();
    }

    private void consumeMessages() {

        var containerOptions = StreamMessageListenerContainer.StreamMessageListenerContainerOptions.builder()
                .batchSize(10)
                .pollTimeout(Duration.ofMillis(100))
                .build();

        listenerContainer = StreamMessageListenerContainer.create(connectionFactory, containerOptions);

        listenerContainer.receive(
                org.springframework.data.redis.connection.stream.Consumer.from(consumerGroup, consumerName),
                StreamOffset.create(streamName, ReadOffset.lastConsumed()),
                record -> {
                    if (destroyed) {
                        return;
                    }

                    try {
                        Map<String, String> eventData = record.getValue();
                        CdcEvent event = new CdcEvent(
                                eventData.get(FieldName.OPERATION),
                                eventData.get(FieldName.COLLECTION),
                                eventData.get(FieldName.DOCUMENT_ID),
                                eventData.get(FieldName.BEFORE),
                                eventData.get(FieldName.AFTER),
                                "true".equals(eventData.get(FieldName.LAST_SNAPSHOT))
                        );

                        Consumer<CdcEvent> handler = eventHandler.get();
                        if (handler != null) {
                            handler.accept(event);
                        }

                        streamOps.acknowledge(streamName, consumerGroup, record.getId().getValue());
                        streamOps.delete(streamName, record.getId().getValue());
                    } catch (Exception e) {
                        if (!destroyed) {
                            log.error("Error processing message: {}: {}", record.getId(), e.getMessage(), e);
                        }
                    }
                });

        listenerContainer.start();
        log.info("Redis CDC consumer started, listening to stream: {}", streamName);
    }

    @Override
    public void onEvent(Consumer<CdcEvent> handler) {
        this.eventHandler.set(handler);
    }

    @Override
    public void stop() {
        destroy();
    }

    @Override
    public void destroy() {
        if (destroyed) {
            return;
        }
        destroyed = true;

        if (listenerContainer != null) {
            log.info("Stopping Redis CDC consumer...");
            try {
                listenerContainer.stop();
            } catch (Exception e) {
                log.warn("Error stopping listener container: {}", e.getMessage());
            }
        }
    }

    private void ensureStreamAndConsumerGroupExist() {
        try {
            redisTemplate.opsForStream().createGroup(streamName, consumerGroup);
            log.info("Stream {} created with Consumer Group '{}'", streamName, consumerGroup);
        } catch (RedisSystemException e) {
            log.info("Consumer Group '{}' already exists on stream '{}'", consumerGroup, streamName);
        } catch (Exception e) {
            log.error("Failed to create stream/consumer group for stream '{}': {}", streamName, e.getMessage(), e);
        }
    }
}
