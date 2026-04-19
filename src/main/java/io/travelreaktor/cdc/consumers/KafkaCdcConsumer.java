package io.travelreaktor.cdc.consumers;

import io.travelreaktor.cdc.models.CdcEvent;
import io.travelreaktor.cdc.utils.HandlerUtils;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

@Slf4j
public class KafkaCdcConsumer implements CdcConsumer {

    private final String bootstrapServers;
    private final String topic;
    private final String groupId;
    private final AtomicReference<Consumer<CdcEvent>> eventHandler = new AtomicReference<>();
    private KafkaConsumer<String, String> consumer;
    private Thread consumerThread;
    private volatile boolean running = false;

    public KafkaCdcConsumer(String bootstrapServers, String topic, String groupId) {
        this.bootstrapServers = bootstrapServers;
        this.topic = topic;
        this.groupId = groupId;
    }

    @Override
    public void start() {

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");

        this.consumer = new KafkaConsumer<>(props);
        consumer.subscribe(Collections.singletonList(topic));
        running = true;

        consumerThread = new Thread(() -> {
            log.info("Kafka CDC consumer started, listening to topic: {}", topic);
            try {
                while (running) {
                    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
                    for (ConsumerRecord<String, String> record : records) {
                        processRecord(record);
                    }
                    consumer.commitSync();
                }
            } catch (WakeupException e) {
                if (running) {
                    log.error("Kafka consumer woken up unexpectedly", e);
                }
            } finally {
                consumer.close();
            }
        }, "kafka-cdc-consumer");
        consumerThread.setDaemon(true);
        consumerThread.setUncaughtExceptionHandler((t, e) -> log.error("Kafka consumer thread died unexpectedly", e));
        consumerThread.start();
    }

    @Override
    public void stop() {
        running = false;
        if (consumer != null) {
            consumer.wakeup();
        }
        if (consumerThread != null) {
            try {
                consumerThread.join(10_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    @Override
    public void onEvent(Consumer<CdcEvent> handler) {
        this.eventHandler.set(handler);
    }

    private void processRecord(ConsumerRecord<String, String> record) {
        try {
            CdcEvent event = HandlerUtils.OBJECT_MAPPER.readValue(record.value(), CdcEvent.class);
            Consumer<CdcEvent> handler = eventHandler.get();
            if (handler != null) {
                handler.accept(event);
            }
        } catch (Exception e) {
            log.error("Failed to process Kafka record offset={} partition={}: {}",
                    record.offset(), record.partition(), e.getMessage(), e);
        }
    }
}
