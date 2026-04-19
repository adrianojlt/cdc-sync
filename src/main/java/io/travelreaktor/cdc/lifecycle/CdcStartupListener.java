package io.travelreaktor.cdc.lifecycle;

import io.travelreaktor.cdc.configurations.CdcProperties;
import io.travelreaktor.cdc.consumers.CdcConsumer;
import io.travelreaktor.cdc.producers.CdcProducer;
import io.travelreaktor.cdc.services.CdcEventHandler;
import io.travelreaktor.cdc.services.DenormalizingHandler;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.lang.Nullable;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import java.util.List;

@Slf4j
@Component
public class CdcStartupListener {

    private final CdcConsumer cdcConsumer;
    private final CdcProducer cdcProducer;
    private final List<CdcEventHandler> handlers;
    private final DirectCdcProcessor directCdcProcessor;
    private final SnapshotCompletionTracker snapshotTracker;
    private final CdcProperties cdcProperties;

    public CdcStartupListener(
            @Nullable CdcConsumer cdcConsumer,
            @Nullable CdcProducer cdcProducer,
            List<CdcEventHandler> handlers,
            @Nullable DirectCdcProcessor directCdcProcessor,
            List<DenormalizingHandler> denormalizingHandlers,
            CdcProperties cdcProperties) {
        this.cdcConsumer = cdcConsumer;
        this.cdcProducer = cdcProducer;
        this.handlers = handlers;
        this.directCdcProcessor = directCdcProcessor;
        this.cdcProperties = cdcProperties;
        this.snapshotTracker = new SnapshotCompletionTracker(
                cdcProperties.idleTimeoutSeconds(), cdcProperties.dropOnSnapshot(), denormalizingHandlers);

        if (handlers.isEmpty()) {
            log.warn("No CdcEventHandler beans registered - CDC events will be discarded");
        }
        if (denormalizingHandlers.isEmpty()) {
            log.warn("No DenormalizingHandler beans registered - no rebuild will occur after snapshot");
        }
    }

    @EventListener(ApplicationReadyEvent.class)
    public void onApplicationReady() {

        if (directCdcProcessor != null) {
            directCdcProcessor.start();
            return;
        }

        if (cdcConsumer != null && cdcProducer != null) {
            cdcConsumer.onEvent(event -> {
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
            });

            cdcProducer.start();
            cdcConsumer.start();
            return;
        }

        log.error("No CDC processor or consumer configured - check cdc.transport property");
    }

    @PreDestroy
    public void shutdown() {
        snapshotTracker.shutdown();
    }
}
