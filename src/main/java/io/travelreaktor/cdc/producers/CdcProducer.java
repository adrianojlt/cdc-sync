package io.travelreaktor.cdc.producers;

import io.travelreaktor.cdc.models.CdcEvent;

/**
 * Sends CdcEvent records through a transport layer (Redis, Kafka, etc).
 */
public interface CdcProducer {

    /**
     * Sends a CDC event to the transport.
     */
    void send(CdcEvent event);

    /**
     * Starts the producer (e.g., connects to broker, starts Debezium engine).
     */
    void start();

    /**
     * Stops the producer and releases resources.
     */
    void stop();
}
