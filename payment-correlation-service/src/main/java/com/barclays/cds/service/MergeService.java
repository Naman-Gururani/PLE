package com.barclays.cds.service;

import com.barclays.cds.kafka.PaymentRecordProducer;
import com.barclays.cds.metrics.CorrelationMetrics;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Handles surrogate key merge operations with distributed locking.
 *
 * When a record correlates to both an upstream and downstream SK that differ,
 * the upstream SK is authoritative and the downstream SK must be merged into it.
 *
 * Steps:
 * 1. Acquire distributed lock on old_sk
 * 2. Double-check merge hasn't already been done
 * 3. Read old SK metadata
 * 4. Rewrite all FK/pkey indexes to point to new SK
 * 5. Merge metadata into new SK, delete old
 * 6. Store merge mapping for audit
 * 7. Publish UPDATE message to Kafka
 */
@Service
public class MergeService {

    private static final Logger log = LoggerFactory.getLogger(MergeService.class);
    private static final long LOCK_WAIT_SECONDS = 5;
    private static final long LOCK_LEASE_SECONDS = 10;

    private final RedissonClient redissonClient;
    private final RedisStateManager redisStateManager;
    private final PaymentRecordProducer producer;
    private final CorrelationMetrics metrics;

    public MergeService(
            RedissonClient redissonClient,
            RedisStateManager redisStateManager,
            PaymentRecordProducer producer,
            CorrelationMetrics metrics) {
        this.redissonClient = redissonClient;
        this.redisStateManager = redisStateManager;
        this.producer = producer;
        this.metrics = metrics;
    }

    /**
     * Merges old_sk into new_sk with distributed lock protection.
     * Safe to call from multiple pods — only one will perform the merge.
     */
    public void mergeSurrogateKeys(String oldSk, String newSk) {
        long start = System.currentTimeMillis();
        RLock lock = redissonClient.getLock("merge-lock:" + oldSk);

        try {
            boolean acquired = lock.tryLock(LOCK_WAIT_SECONDS, LOCK_LEASE_SECONDS, TimeUnit.SECONDS);

            if (!acquired) {
                log.warn("Could not acquire merge lock for {} → {}", oldSk, newSk);
                metrics.recordMergeLockTimeout();
                return;
            }

            // Double-check if merge was already performed
            String existingMapping = redisStateManager.getMergeMapping(oldSk);
            if (existingMapping != null) {
                log.info("Merge already completed by another pod: {} → {}", oldSk, existingMapping);
                return;
            }

            Map<Object, Object> metadata = redisStateManager.getSkMetadata(oldSk);
            if (metadata.isEmpty()) {
                log.warn("No metadata for {} (may have expired), skipping merge", oldSk);
                return;
            }

            // Perform the merge (single pipeline)
            redisStateManager.executeMerge(oldSk, newSk, metadata);

            // Publish UPDATE message (only old_sk and new_sk)
            producer.sendUpdateMessage(oldSk, newSk);

            long duration = System.currentTimeMillis() - start;
            metrics.recordMerge(duration);

            if (duration > 100) {
                log.warn("Slow merge: {} → {} took {}ms", oldSk, newSk, duration);
            } else {
                log.info("Merged {} → {} in {}ms", oldSk, newSk, duration);
            }

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.error("Interrupted acquiring merge lock for {} → {}", oldSk, newSk, e);
        } catch (Exception e) {
            log.error("Failed to merge {} → {}: {}", oldSk, newSk, e.getMessage(), e);
            metrics.recordMergeFailure();
        } finally {
            if (lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }
}
