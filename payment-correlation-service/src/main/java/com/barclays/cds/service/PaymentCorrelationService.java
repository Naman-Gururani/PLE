package com.barclays.cds.service;

import com.barclays.cds.metrics.CorrelationMetrics;
import org.apache.avro.generic.GenericRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.concurrent.ExecutorService;

/**
 * Core correlation service implementing the surrogate key assignment algorithm.
 *
 * Algorithm:
 * 1. Check PKEY for duplicate / subsequent event → return existing SK
 * 2. Check upstream: my LFK matches upstream's RFK → rfk:{lfk_value}:{ts}
 * 3. Check downstream: my RFK matches downstream's LFK → lfk:{rfk_value}:{ts}
 * 4. Determine final SK:
 *    - Both found and differ → merge (upstream is authoritative)
 *    - One found → use it
 *    - None found → generate new SK
 * 5. Store all indexes (pipelined)
 * 6. Return SK for Kafka publish
 */
@Service
public class PaymentCorrelationService {

    private static final Logger log = LoggerFactory.getLogger(PaymentCorrelationService.class);

    private final FieldExtractionService fieldExtractor;
    private final RedisStateManager redisStateManager;
    private final SurrogateKeyGenerator skGenerator;
    private final MergeService mergeService;
    private final CorrelationMetrics metrics;
    private final ExecutorService mergeExecutor;

    public PaymentCorrelationService(
            FieldExtractionService fieldExtractor,
            RedisStateManager redisStateManager,
            SurrogateKeyGenerator skGenerator,
            MergeService mergeService,
            CorrelationMetrics metrics,
            @Qualifier("mergeExecutor") ExecutorService mergeExecutor) {
        this.fieldExtractor = fieldExtractor;
        this.redisStateManager = redisStateManager;
        this.skGenerator = skGenerator;
        this.mergeService = mergeService;
        this.metrics = metrics;
        this.mergeExecutor = mergeExecutor;
    }

    /**
     * Processes a single payment record and assigns a surrogate key.
     *
     * @param record      the Avro GenericRecord from Kafka
     * @param serviceName the source system name (e.g., "BFG")
     * @return the assigned surrogate key
     */
    public String processRecord(GenericRecord record, String serviceName) {
        long start = System.currentTimeMillis();

        String pkey = safeString(record.get("pkey"));
        String ss = safeString(record.get("ss"));
        long timestamp = (Long) record.get("event_initiating_timestamp");

        MDC.put("pkey", pkey);
        MDC.put("sourceSystem", ss);

        try {
            // STEP 1: Check for existing SK via PKEY (duplicate / null FK handling)
            String existingSk = redisStateManager.findByPkey(pkey, timestamp, ss);
            if (existingSk != null) {
                log.debug("Duplicate/subsequent event: pkey={}, sk={}", pkey, existingSk);
                metrics.recordDuplicate();

                // Update indexes if FKs are now populated
                List<String> lfks = fieldExtractor.extractLfks(record, serviceName);
                List<String> rfks = fieldExtractor.extractRfks(record, serviceName);

                if (!lfks.isEmpty() || !rfks.isEmpty()) {
                    redisStateManager.storeIndexes(pkey, lfks, rfks, ss, timestamp, existingSk);
                    log.debug("Updated FK indexes for existing pkey={}", pkey);
                }

                return existingSk;
            }

            // Extract FK values from payload
            List<String> lfks = fieldExtractor.extractLfks(record, serviceName);
            List<String> rfks = fieldExtractor.extractRfks(record, serviceName);

            // STEP 2: Check upstream via LFKs (my LFK = upstream's RFK)
            String upstreamSk = redisStateManager.findUpstreamSk(lfks, timestamp);

            // STEP 3: Check downstream via RFKs (my RFK = downstream's LFK)
            String downstreamSk = redisStateManager.findDownstreamSk(rfks, timestamp);

            // STEP 4: Determine final surrogate key
            String finalSk;

            if (upstreamSk != null && downstreamSk != null && !upstreamSk.equals(downstreamSk)) {
                // MERGE: upstream is authoritative
                finalSk = upstreamSk;
                log.info("Merge needed: {} → {} for pkey={}", downstreamSk, upstreamSk, pkey);

                String capturedDownstreamSk = downstreamSk;
                String capturedUpstreamSk = upstreamSk;
                mergeExecutor.submit(() -> {
                    try {
                        mergeService.mergeSurrogateKeys(capturedDownstreamSk, capturedUpstreamSk);
                    } catch (Exception e) {
                        log.error("Async merge failed: {} → {}", capturedDownstreamSk, capturedUpstreamSk, e);
                    }
                });

            } else if (upstreamSk != null) {
                finalSk = upstreamSk;
                log.debug("Using upstream SK={} for pkey={}", upstreamSk, pkey);

            } else if (downstreamSk != null) {
                finalSk = downstreamSk;
                log.debug("Using downstream SK={} for pkey={}", downstreamSk, pkey);

            } else {
                finalSk = skGenerator.generateSurrogateKey();
                log.debug("Generated new SK={} for pkey={}", finalSk, pkey);

                if (lfks.isEmpty() && rfks.isEmpty()) {
                    metrics.recordOrphan();
                    log.info("Record with no FKs: pkey={}, ss={}", pkey, ss);
                }
            }

            // STEP 5: Store all indexes (pipelined)
            redisStateManager.storeIndexes(pkey, lfks, rfks, ss, timestamp, finalSk);

            long duration = System.currentTimeMillis() - start;
            metrics.recordProcessed(duration);
            MDC.put("surrogateKey", finalSk);

            if (duration > 50) {
                log.warn("Slow processing: pkey={}, sk={}, took {}ms", pkey, finalSk, duration);
            }

            return finalSk;

        } finally {
            MDC.remove("pkey");
            MDC.remove("sourceSystem");
            MDC.remove("surrogateKey");
        }
    }

    private String safeString(Object value) {
        return value != null ? value.toString() : "";
    }
}
