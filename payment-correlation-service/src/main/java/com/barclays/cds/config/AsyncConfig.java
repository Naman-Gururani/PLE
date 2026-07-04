package com.barclays.cds.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Async configuration for merge operations.
 * Merge is done asynchronously to avoid blocking the main processing thread.
 */
@Configuration
public class AsyncConfig {

    @Value("${payment.processing.merge-executor.core-pool-size:10}")
    private int corePoolSize;

    @Value("${payment.processing.merge-executor.max-pool-size:50}")
    private int maxPoolSize;

    @Value("${payment.processing.merge-executor.queue-capacity:1000}")
    private int queueCapacity;

    @Bean(name = "mergeExecutor", destroyMethod = "shutdown")
    public ExecutorService mergeExecutor() {
        return new ThreadPoolExecutor(
                corePoolSize,
                maxPoolSize,
                60L, TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(queueCapacity),
                new MergeThreadFactory(),
                new ThreadPoolExecutor.CallerRunsPolicy()
        );
    }

    private static class MergeThreadFactory implements ThreadFactory {
        private final AtomicInteger counter = new AtomicInteger(1);

        @Override
        public Thread newThread(Runnable r) {
            Thread thread = new Thread(r);
            thread.setName("merge-thread-" + counter.getAndIncrement());
            thread.setDaemon(true);
            return thread;
        }
    }
}
