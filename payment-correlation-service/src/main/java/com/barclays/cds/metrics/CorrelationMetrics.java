package com.barclays.cds.metrics;

import io.micrometer.core.instrument.*;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * Prometheus metrics for the payment correlation service.
 * Tracks record processing, merges, duplicates, orphans, and latencies.
 */
@Component
public class CorrelationMetrics {

    private final Counter recordsProcessed;
    private final Counter mergesPerformed;
    private final Counter mergeFailures;
    private final Counter mergeLockTimeouts;
    private final Counter duplicatesDetected;
    private final Counter orphanRecords;
    private final Timer processingLatency;
    private final Timer mergeLatency;
    private final Timer lookupLatency;

    public CorrelationMetrics(MeterRegistry registry) {
        this.recordsProcessed = Counter.builder("payment.records.processed")
                .description("Total records processed")
                .register(registry);

        this.mergesPerformed = Counter.builder("payment.merges.performed")
                .description("Total merge operations completed")
                .register(registry);

        this.mergeFailures = Counter.builder("payment.merges.failures")
                .description("Total merge operations failed")
                .register(registry);

        this.mergeLockTimeouts = Counter.builder("payment.merges.lock.timeouts")
                .description("Total merge lock acquisition timeouts")
                .register(registry);

        this.duplicatesDetected = Counter.builder("payment.duplicates.detected")
                .description("Total duplicate/subsequent records detected via pkey")
                .register(registry);

        this.orphanRecords = Counter.builder("payment.orphan.records")
                .description("Records with no FK correlations")
                .register(registry);

        this.processingLatency = Timer.builder("payment.processing.latency")
                .description("End-to-end record processing time")
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(registry);

        this.mergeLatency = Timer.builder("payment.merge.latency")
                .description("Time to complete a merge operation")
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(registry);

        this.lookupLatency = Timer.builder("payment.lookup.latency")
                .description("Time to lookup surrogate key in Redis")
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(registry);
    }

    public void recordProcessed(long durationMs) {
        recordsProcessed.increment();
        processingLatency.record(durationMs, TimeUnit.MILLISECONDS);
    }

    public void recordMerge(long durationMs) {
        mergesPerformed.increment();
        mergeLatency.record(durationMs, TimeUnit.MILLISECONDS);
    }

    public void recordMergeFailure() {
        mergeFailures.increment();
    }

    public void recordMergeLockTimeout() {
        mergeLockTimeouts.increment();
    }

    public void recordDuplicate() {
        duplicatesDetected.increment();
    }

    public void recordOrphan() {
        orphanRecords.increment();
    }

    public <T> T timeLookup(Supplier<T> operation) {
        return lookupLatency.record(operation);
    }
}
