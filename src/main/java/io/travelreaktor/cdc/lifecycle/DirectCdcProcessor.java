package io.travelreaktor.cdc.lifecycle;

import io.debezium.config.Configuration;
import io.debezium.embedded.Connect;
import io.debezium.engine.DebeziumEngine;
import io.debezium.engine.RecordChangeEvent;
import io.debezium.engine.format.ChangeEventFormat;
import io.travelreaktor.cdc.models.CdcEvent;
import io.travelreaktor.cdc.services.CdcEventHandler;
import io.travelreaktor.cdc.services.DenormalizingHandler;
import io.travelreaktor.cdc.utils.DebeziumEventMapper;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.connect.source.SourceRecord;
import org.springframework.beans.factory.DisposableBean;

import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@Slf4j
public class DirectCdcProcessor implements DisposableBean {

    private final ExecutorService executor;
    private final List<CdcEventHandler> handlers;
    private final DebeziumEngine<RecordChangeEvent<SourceRecord>> engine;
    private final SnapshotCompletionTracker snapshotTracker;

    public DirectCdcProcessor(
            Configuration config,
            List<CdcEventHandler> handlers,
            List<DenormalizingHandler> denormalizingHandlers,
            boolean dropOnSnapshot,
            long idleTimeoutSeconds) {

        this.handlers = handlers;
        this.snapshotTracker = new SnapshotCompletionTracker(idleTimeoutSeconds, dropOnSnapshot, denormalizingHandlers);
        this.executor = Executors.newSingleThreadExecutor();

        this.engine = DebeziumEngine.create(ChangeEventFormat.of(Connect.class))
                .using(config.asProperties())
                .notifying(this::handleDebeziumEvent)
                .build();
    }

    public void start() {
        log.info("Using direct CDC transport (Debezium -> handlers, no message broker)");
        this.executor.execute(engine);
    }

    @Override
    public void destroy() {
        snapshotTracker.shutdown();
        try {
            engine.close();
        } catch (Exception e) {
            log.error("Error stopping Debezium engine: {}", e.getMessage(), e);
        }
        executor.shutdownNow();
    }

    private void handleDebeziumEvent(RecordChangeEvent<SourceRecord> debeziumEvent) {
        CdcEvent event = DebeziumEventMapper.map(debeziumEvent);
        if (event == null) {
            return;
        }

        for (CdcEventHandler handler : handlers) {
            try {
                handler.handle(event);
            } catch (Exception e) {
                log.error("Handler failed [{}] for table={} id={}: {}",
                        handler.getClass().getSimpleName(),
                        event.collection(), event.documentId(), e.getMessage(), e);
            }
        }

        snapshotTracker.onEvent(event.operation(), event.lastSnapshot());
    }
}
