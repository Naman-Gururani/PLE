package com.barclays.cds.service;

import com.barclays.cds.metrics.CorrelationMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.connection.StringRedisConnection;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.retry.annotation.Backoff;
import org.springframework.retry.annotation.Retryable;
import org.springframework.stereotype.Service;

import java.util.*;
import java.util.concurrent.TimeUnit;

/**
 * Manages all Redis state for the correlation service.
 *
 * Redis Key Structures:
 *   pkey:{pkey}:{timestamp}:{ss}           → surrogate_key
 *   lfk:{lfk_value}:{timestamp}            → surrogate_key
 *   rfk:{rfk_value}:{timestamp}            → surrogate_key
 *   sk_meta:{surrogate_key}                → HASH {lfks, rfks, pkeys}
 *   merge:{old_sk}                         → new_sk
 *   sequence:{YYYYMMDD}                    → counter
 */
@Service
public class RedisStateManager {

    private static final Logger log = LoggerFactory.getLogger(RedisStateManager.class);

    private final StringRedisTemplate redisTemplate;
    private final CorrelationMetrics metrics;
    private final long ttlSeconds;

    public RedisStateManager(
            StringRedisTemplate redisTemplate,
            CorrelationMetrics metrics,
            @Value("${payment.redis.ttl-days:7}") int ttlDays) {
        this.redisTemplate = redisTemplate;
        this.metrics = metrics;
        this.ttlSeconds = ttlDays * 86400L;
    }

    // ============================
    //  LOOKUP OPERATIONS
    // ============================

    /**
     * Checks if a surrogate key already exists for this pkey + timestamp + ss.
     */
    @Retryable(maxAttempts = 3, backoff = @Backoff(delay = 100, multiplier = 2))
    public String findByPkey(String pkey, long timestamp, String ss) {
        String key = buildPkeyKey(pkey, timestamp, ss);
        return redisTemplate.opsForValue().get(key);
    }

    /**
     * Finds upstream SK: my LFK should match upstream's RFK.
     * Lookup: rfk:{lfk_value}:{timestamp}
     */
    @Retryable(maxAttempts = 3, backoff = @Backoff(delay = 100, multiplier = 2))
    public String findUpstreamSk(List<String> lfks, long timestamp) {
        if (lfks == null || lfks.isEmpty()) {
            return null;
        }
        for (String lfkValue : lfks) {
            String key = "rfk:" + lfkValue + ":" + timestamp;
            String sk = redisTemplate.opsForValue().get(key);
            if (sk != null) {
                log.debug("Found upstream SK={} via rfk:{}", sk, lfkValue);
                return sk;
            }
        }
        return null;
    }

    /**
     * Finds downstream SK: my RFK should match downstream's LFK.
     * Lookup: lfk:{rfk_value}:{timestamp}
     */
    @Retryable(maxAttempts = 3, backoff = @Backoff(delay = 100, multiplier = 2))
    public String findDownstreamSk(List<String> rfks, long timestamp) {
        if (rfks == null || rfks.isEmpty()) {
            return null;
        }
        for (String rfkValue : rfks) {
            String key = "lfk:" + rfkValue + ":" + timestamp;
            String sk = redisTemplate.opsForValue().get(key);
            if (sk != null) {
                log.debug("Found downstream SK={} via lfk:{}", sk, rfkValue);
                return sk;
            }
        }
        return null;
    }

    /**
     * Checks the merge mapping table.
     */
    public String getMergeMapping(String oldSk) {
        return redisTemplate.opsForValue().get("merge:" + oldSk);
    }

    // ============================
    //  STORE OPERATIONS (Pipelined)
    // ============================

    /**
     * Stores all indexes for a record in a single Redis pipeline.
     * Uses append semantics for sk_meta: reads existing values and concatenates.
     */
    public void storeIndexes(
            String pkey,
            List<String> lfks,
            List<String> rfks,
            String ss,
            long timestamp,
            String surrogateKey) {

        String pkeyEntry = pkey + ":" + timestamp + ":" + ss;
        List<String> lfkEntries = new ArrayList<>();
        for (String lfk : lfks) {
            lfkEntries.add(lfk + ":" + timestamp);
        }
        List<String> rfkEntries = new ArrayList<>();
        for (String rfk : rfks) {
            rfkEntries.add(rfk + ":" + timestamp);
        }

        String metaKey = "sk_meta:" + surrogateKey;

        // Read existing metadata for append
        Map<Object, Object> existingMeta = redisTemplate.opsForHash().entries(metaKey);

        String mergedLfks = appendCsv((String) existingMeta.get("lfks"), lfkEntries);
        String mergedRfks = appendCsv((String) existingMeta.get("rfks"), rfkEntries);
        String mergedPkeys = appendCsv((String) existingMeta.get("pkeys"), Collections.singletonList(pkeyEntry));

        // Execute all writes in a single pipeline
        redisTemplate.executePipelined((RedisCallback<Object>) connection -> {
            StringRedisConnection conn = (StringRedisConnection) connection;

            conn.setEx(buildPkeyKey(pkey, timestamp, ss), ttlSeconds, surrogateKey);

            for (String lfk : lfks) {
                conn.setEx("lfk:" + lfk + ":" + timestamp, ttlSeconds, surrogateKey);
            }

            for (String rfk : rfks) {
                conn.setEx("rfk:" + rfk + ":" + timestamp, ttlSeconds, surrogateKey);
            }

            if (!mergedLfks.isEmpty()) {
                conn.hSet(metaKey, "lfks", mergedLfks);
            }
            if (!mergedRfks.isEmpty()) {
                conn.hSet(metaKey, "rfks", mergedRfks);
            }
            conn.hSet(metaKey, "pkeys", mergedPkeys);
            conn.expire(metaKey, ttlSeconds);

            return null;
        });

        log.debug("Stored indexes for pkey={}, sk={}", pkey, surrogateKey);
    }

    // ============================
    //  MERGE SUPPORT
    // ============================

    public Map<Object, Object> getSkMetadata(String surrogateKey) {
        return redisTemplate.opsForHash().entries("sk_meta:" + surrogateKey);
    }

    /**
     * Performs the merge rewrite: updates all FK/pkey indexes from old_sk to new_sk,
     * merges metadata, deletes old metadata, and stores the merge mapping.
     */
    public void executeMerge(String oldSk, String newSk, Map<Object, Object> metadata) {
        List<String> lfkList = parseCsv((String) metadata.get("lfks"));
        List<String> rfkList = parseCsv((String) metadata.get("rfks"));
        List<String> pkeyList = parseCsv((String) metadata.get("pkeys"));

        Map<Object, Object> newMeta = redisTemplate.opsForHash().entries("sk_meta:" + newSk);
        String mergedLfks = appendCsv((String) newMeta.get("lfks"), lfkList);
        String mergedRfks = appendCsv((String) newMeta.get("rfks"), rfkList);
        String mergedPkeys = appendCsv((String) newMeta.get("pkeys"), pkeyList);

        redisTemplate.executePipelined((RedisCallback<Object>) connection -> {
            StringRedisConnection conn = (StringRedisConnection) connection;

            for (String lfkEntry : lfkList) {
                String[] parts = splitEntry(lfkEntry);
                if (parts.length >= 2) {
                    conn.set("lfk:" + parts[0] + ":" + parts[1], newSk);
                }
            }

            for (String rfkEntry : rfkList) {
                String[] parts = splitEntry(rfkEntry);
                if (parts.length >= 2) {
                    conn.set("rfk:" + parts[0] + ":" + parts[1], newSk);
                }
            }

            for (String pkeyEntry : pkeyList) {
                String[] parts = splitEntry(pkeyEntry);
                if (parts.length >= 3) {
                    conn.set("pkey:" + parts[0] + ":" + parts[1] + ":" + parts[2], newSk);
                }
            }

            String newMetaKey = "sk_meta:" + newSk;
            if (!mergedLfks.isEmpty()) {
                conn.hSet(newMetaKey, "lfks", mergedLfks);
            }
            if (!mergedRfks.isEmpty()) {
                conn.hSet(newMetaKey, "rfks", mergedRfks);
            }
            conn.hSet(newMetaKey, "pkeys", mergedPkeys);
            conn.expire(newMetaKey, ttlSeconds);

            conn.del("sk_meta:" + oldSk);
            conn.setEx("merge:" + oldSk, ttlSeconds, newSk);

            return null;
        });

        log.info("Merge rewrite complete: {} → {} (lfks={}, rfks={}, pkeys={})",
                oldSk, newSk, lfkList.size(), rfkList.size(), pkeyList.size());
    }

    // ============================
    //  UTILITY METHODS
    // ============================

    private String buildPkeyKey(String pkey, long timestamp, String ss) {
        return "pkey:" + pkey + ":" + timestamp + ":" + ss;
    }

    private String appendCsv(String existing, List<String> newEntries) {
        if (newEntries == null || newEntries.isEmpty()) {
            return existing != null ? existing : "";
        }

        Set<String> entries = new LinkedHashSet<>();

        if (existing != null && !existing.isBlank()) {
            for (String e : existing.split(",")) {
                String trimmed = e.trim();
                if (!trimmed.isEmpty()) {
                    entries.add(trimmed);
                }
            }
        }

        for (String e : newEntries) {
            String trimmed = e.trim();
            if (!trimmed.isEmpty()) {
                entries.add(trimmed);
            }
        }

        return String.join(",", entries);
    }

    private List<String> parseCsv(String csv) {
        if (csv == null || csv.isBlank()) {
            return Collections.emptyList();
        }
        List<String> result = new ArrayList<>();
        for (String s : csv.split(",")) {
            String trimmed = s.trim();
            if (!trimmed.isEmpty()) {
                result.add(trimmed);
            }
        }
        return result;
    }

    private String[] splitEntry(String entry) {
        if (entry == null || entry.isBlank()) {
            return new String[0];
        }
        return entry.split(":");
    }
}
