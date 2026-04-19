package io.travelreaktor.cdc.producers;

import io.debezium.config.Configuration;
import io.debezium.embedded.Connect;
import io.debezium.engine.DebeziumEngine;
import io.debezium.engine.RecordChangeEvent;
import io.debezium.engine.format.ChangeEventFormat;
import io.travelreaktor.cdc.models.CdcEvent;
import io.travelreaktor.cdc.models.FieldName;
import io.travelreaktor.cdc.utils.DebeziumEventMapper;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.connect.source.SourceRecord;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.data.redis.connection.stream.StreamRecords;
import org.springframework.data.redis.core.StreamOperations;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@Slf4j
public class RedisCdcProducer implements CdcProducer, DisposableBean {

    private static final long DEFAULT_TRIM_MAX = 5000;

    private final String streamName;
    private final long trimMax;
    private final ExecutorService executor;
    private final StreamOperations<String, String, String> streamOps;
    private final DebeziumEngine<RecordChangeEvent<SourceRecord>> engine;

    public RedisCdcProducer(
            Configuration config,
            StringRedisTemplate redisTemplate,
            String streamName,
            long trimMax) {

        this.streamName = streamName;
        this.trimMax = trimMax;
        this.streamOps = redisTemplate.opsForStream();
        this.executor = Executors.newSingleThreadExecutor();

        engine = DebeziumEngine.create(ChangeEventFormat.of(Connect.class))
                .using(config.asProperties())
                .notifying(this::handleDebeziumEvent)
                .build();
    }

    public RedisCdcProducer(
            Configuration config,
            StringRedisTemplate redisTemplate,
            String streamName) {
        this(config, redisTemplate, streamName, DEFAULT_TRIM_MAX);
    }

    @Override
    public void start() {
        this.executor.execute(engine);
        log.info("Redis CDC producer started, sending to stream: {}", streamName);
    }

    @Override
    public void destroy() {
        stop();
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
        executor.shutdownNow();
    }

    @Override
    public void send(CdcEvent event) {
        Map<String, String> redisEvent = new HashMap<>();

        redisEvent.put(FieldName.OPERATION, event.operation());
        redisEvent.put(FieldName.COLLECTION, event.collection());
        redisEvent.put(FieldName.DOCUMENT_ID, event.documentId());
        redisEvent.put(FieldName.BEFORE, event.before());
        redisEvent.put(FieldName.AFTER, event.after());
        redisEvent.put(FieldName.LAST_SNAPSHOT, String.valueOf(event.lastSnapshot()));

        var record = StreamRecords
                .newRecord()
                .ofObject(redisEvent)
                .withStreamKey(streamName);

        streamOps.trim(streamName, trimMax, true);
        streamOps.add(record);
    }

    private void handleDebeziumEvent(RecordChangeEvent<SourceRecord> debeziumEvent) {
        CdcEvent event = DebeziumEventMapper.map(debeziumEvent);
        if (event == null) {
            return;
        }
        send(event);
    }
}
