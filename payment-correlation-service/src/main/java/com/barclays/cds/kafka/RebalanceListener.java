package com.barclays.cds.kafka;

import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Collection;

/**
 * Handles Kafka consumer group rebalance events.
 * Logs partition assignments and revocations for observability.
 */
@Component
public class RebalanceListener implements ConsumerRebalanceListener {

    private static final Logger log = LoggerFactory.getLogger(RebalanceListener.class);

    @Override
    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
        if (!partitions.isEmpty()) {
            log.warn("Partitions REVOKED: count={}", partitions.size());
        }
    }

    @Override
    public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
        log.info("Partitions ASSIGNED: count={}", partitions.size());
    }
}
