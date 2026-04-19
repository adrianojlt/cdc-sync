package io.travelreaktor.cdc.lifecycle;

import io.travelreaktor.cdc.models.Operations;
import io.travelreaktor.cdc.services.DenormalizingHandler;
import lombok.extern.slf4j.Slf4j;

import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

@Slf4j
public class SnapshotCompletionTracker {

    private final long idleTimeoutSeconds;
    private final boolean dropOnSnapshot;
    private final List<DenormalizingHandler> denormalizingHandlers;
    private final ScheduledExecutorService scheduler;

    private volatile boolean seenReadEvent = false;
    private volatile boolean snapshotComplete = false;
    private ScheduledFuture<?> idleRebuildTask;

    public SnapshotCompletionTracker(long idleTimeoutSeconds, boolean dropOnSnapshot,
                                     List<DenormalizingHandler> denormalizingHandlers) {
        this.idleTimeoutSeconds = idleTimeoutSeconds;
        this.dropOnSnapshot = dropOnSnapshot;
        this.denormalizingHandlers = denormalizingHandlers;
        this.scheduler = Executors.newSingleThreadScheduledExecutor();
    }

    public void onEvent(String operation, boolean lastSnapshot) {
        if (Operations.READ.equals(operation)) {
            seenReadEvent = true;

            if (lastSnapshot) {
                log.info("Detected lastSnapshot marker - snapshot complete");
                triggerRebuild();
                return;
            }

            rescheduleIdleTimer();
            return;
        }

        if (seenReadEvent) {
            triggerRebuild();
        }
    }

    public synchronized void triggerRebuild() {
        if (snapshotComplete) {
            return;
        }
        snapshotComplete = true;

        if (idleRebuildTask != null) {
            idleRebuildTask.cancel(false);
        }

        log.info("Snapshot complete - rebuilding all denormalized collections (dropFirst={})", dropOnSnapshot);
        for (DenormalizingHandler handler : denormalizingHandlers) {
            try {
                handler.rebuildAll(dropOnSnapshot);
            } catch (Exception e) {
                log.error("Rebuild failed [{}]: {}", handler.getClass().getSimpleName(), e.getMessage(), e);
            }
        }
        log.info("Rebuilding completed for {} handlers", denormalizingHandlers.size());
    }

    private synchronized void rescheduleIdleTimer() {
        if (snapshotComplete) {
            return;
        }

        if (idleRebuildTask != null) {
            idleRebuildTask.cancel(false);
        }

        idleRebuildTask = scheduler.schedule(() -> {
            log.warn("No events for {}s after last snapshot row - triggering rebuild via idle timeout", idleTimeoutSeconds);
            triggerRebuild();
        }, idleTimeoutSeconds, TimeUnit.SECONDS);
    }

    public void shutdown() {
        scheduler.shutdownNow();
    }
}
