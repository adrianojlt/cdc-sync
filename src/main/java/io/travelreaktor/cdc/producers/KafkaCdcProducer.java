package io.travelreaktor.cdc.producers;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.debezium.config.Configuration;
import io.debezium.embedded.Connect;
import io.debezium.engine.DebeziumEngine;
import io.debezium.engine.RecordChangeEvent;
import io.debezium.engine.format.ChangeEventFormat;
import io.travelreaktor.cdc.models.CdcEvent;
import io.travelreaktor.cdc.utils.DebeziumEventMapper;
import io.travelreaktor.cdc.utils.HandlerUtils;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.connect.source.SourceRecord;

import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@Slf4j
public class KafkaCdcProducer implements CdcProducer {

    private final String topic;
    private final String bootstrapServers;
    private final ExecutorService executor;
    private final DebeziumEngine<RecordChangeEvent<SourceRecord>> engine;
    private KafkaProducer<String, String> producer;

    public KafkaCdcProducer(
            Configuration config,
            String bootstrapServers,
            String topic) {
        this.bootstrapServers = bootstrapServers;
        this.topic = topic;
        this.executor = Executors.newSingleThreadExecutor();

        this.engine = DebeziumEngine.create(ChangeEventFormat.of(Connect.class))
                .using(config.asProperties())
                .notifying(this::handleDebeziumEvent)
                .build();
    }

    @Override
    public void start() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        this.producer = new KafkaProducer<>(props);
        log.info("Kafka CDC producer started, sending to topic: {}", topic);

        this.executor.execute(engine);
    }

    @Override
    public void send(CdcEvent event) {
        try {
            String value = HandlerUtils.OBJECT_MAPPER.writeValueAsString(event);
            ProducerRecord<String, String> record = new ProducerRecord<>(topic, event.documentId(), value);
            producer.send(record, (metadata, exception) -> {
                if (exception != null) {
                    log.error("Failed to send CDC event to Kafka topic={}: {}", topic, exception.getMessage(), exception);
                }
            });
        } catch (JsonProcessingException e) {
            log.error("Failed to serialize CDC event: {}", e.getMessage(), e);
        }
    }

    @Override
    public void stop() {
        try {
            if (engine != null) {
                engine.close();
            }
        } catch (Exception e) {
            log.error("Error stopping engine: {}", e.getMessage(), e);
        }

        if (producer != null) {
            producer.close();
        }

        executor.shutdownNow();
    }

    private void handleDebeziumEvent(RecordChangeEvent<SourceRecord> debeziumEvent) {
        CdcEvent event = DebeziumEventMapper.map(debeziumEvent);
        if (event == null) {
            return;
        }
        send(event);
    }
}
