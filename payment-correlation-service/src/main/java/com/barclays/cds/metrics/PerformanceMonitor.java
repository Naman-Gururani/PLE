package com.barclays.cds.metrics;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.Properties;

/**
 * Scheduled health checks for Redis.
 * Monitors memory usage and logs warnings when thresholds are exceeded.
 */
@Component
public class PerformanceMonitor {

    private static final Logger log = LoggerFactory.getLogger(PerformanceMonitor.class);
    private static final double MEMORY_WARNING_THRESHOLD = 0.85;

    private final RedisConnectionFactory redisConnectionFactory;

    public PerformanceMonitor(RedisConnectionFactory redisConnectionFactory) {
        this.redisConnectionFactory = redisConnectionFactory;
    }

    @Scheduled(fixedDelay = 60000)
    public void checkRedisMemory() {
        try {
            Properties info = redisConnectionFactory.getConnection()
                    .serverCommands()
                    .info("memory");

            if (info == null) {
                log.warn("Could not retrieve Redis memory info");
                return;
            }

            String usedMemoryStr = info.getProperty("used_memory");
            String maxMemoryStr = info.getProperty("maxmemory");

            if (usedMemoryStr == null || maxMemoryStr == null) {
                return;
            }

            long usedMemory = Long.parseLong(usedMemoryStr);
            long maxMemory = Long.parseLong(maxMemoryStr);

            if (maxMemory > 0) {
                double usage = (double) usedMemory / maxMemory;
                String usedMB = String.format("%.1f MB", usedMemory / (1024.0 * 1024.0));
                String maxMB = String.format("%.1f MB", maxMemory / (1024.0 * 1024.0));

                if (usage > MEMORY_WARNING_THRESHOLD) {
                    log.error("CRITICAL: Redis memory at {}: {} / {}",
                            String.format("%.1f%%", usage * 100), usedMB, maxMB);
                } else {
                    log.info("Redis memory: {} / {} ({})",
                            usedMB, maxMB, String.format("%.1f%%", usage * 100));
                }
            }
        } catch (Exception e) {
            log.warn("Failed to check Redis memory: {}", e.getMessage());
        }
    }
}
