package io.travelreaktor.cdc.services;

import io.travelreaktor.cdc.models.CdcEvent;

/**
 * Handles a raw CDC event.
 * Implement and register as a Spring @Service bean to receive all CDC events.
 */
public interface CdcEventHandler {
    /**
     * Called once per CDC event (from Debezium, after transport).
     * @param event immutable CDC event
     */
    void handle(CdcEvent event);
}
