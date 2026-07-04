package com.barclays.cds.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.concurrent.TimeUnit;

/**
 * Generates globally unique surrogate keys using Redis atomic INCR.
 * Format: SK-{YYYYMMDD}-{0000000001}
 *
 * Each day gets its own sequence counter in Redis, with a 30-day TTL.
 */
@Service
public class SurrogateKeyGenerator {

    private static final Logger log = LoggerFactory.getLogger(SurrogateKeyGenerator.class);
    private static final DateTimeFormatter DATE_FORMAT = DateTimeFormatter.BASIC_ISO_DATE;
    private static final long SEQUENCE_TTL_DAYS = 30;

    private final StringRedisTemplate redisTemplate;

    public SurrogateKeyGenerator(StringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
    }

    /**
     * Generates a new unique surrogate key.
     * Uses Redis INCR for atomic sequence generation across all pods.
     *
     * @return a surrogate key like "SK-20260301-0000000001"
     */
    public String generateSurrogateKey() {
        String today = LocalDate.now().format(DATE_FORMAT);
        String sequenceKey = "sequence:" + today;

        Long sequence = redisTemplate.opsForValue().increment(sequenceKey);

        if (sequence != null && sequence == 1L) {
            redisTemplate.expire(sequenceKey, SEQUENCE_TTL_DAYS, TimeUnit.DAYS);
        }

        String surrogateKey = String.format("SK-%s-%010d", today, sequence);
        log.debug("Generated surrogate key: {}", surrogateKey);
        return surrogateKey;
    }
}
