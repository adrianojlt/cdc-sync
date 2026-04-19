package io.travelreaktor.cdc.consumers;

import io.travelreaktor.cdc.models.CdcEvent;

import java.util.function.Consumer;

/**
 * Consumes CdcEvent records from a transport layer (Redis, Kafka, etc).
 */
public interface CdcConsumer {

    /**
     * Starts consuming events from the transport.
     */
    void start();

    /**
     * Stops consuming and releases resources.
     */
    void stop();

    /**
     * Registers a handler to be called for each consumed event.
     */
    void onEvent(Consumer<CdcEvent> handler);
}
