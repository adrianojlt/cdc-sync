package io.travelreaktor.cdc.services;

import io.travelreaktor.cdc.models.CdcEvent;

/**
 * Extends CdcEventHandler with a rebuild callback after snapshot completion.
 * Implement and register as a Spring @Service bean to both handle live events
 * and rebuild denormalized collections after the initial snapshot.
 */
public interface DenormalizingHandler extends CdcEventHandler {

    /**
     * Rebuild the target collection(s) from raw_* data.
     * Called once after the initial Debezium snapshot completes.
     *
     * @param dropFirst when {@code true}, drops the collection before rebuilding (initial migration);
     *                  when {@code false}, upserts into the existing collection (safe restart).
     */
    void rebuildAll(boolean dropFirst);
}
