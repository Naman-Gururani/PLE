package com.barclays.cds.kafka;

import com.barclays.cds.config.ServiceProperties;
import com.barclays.cds.metrics.CorrelationMetrics;
import com.barclays.cds.service.PaymentCorrelationService;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * Kafka consumer for payment records from all service input topics.
 *
 * Exactly-once consume-transform-produce:
 * 1. Consume message from input topic
 * 2. Process record (Redis operations, SK assignment)
 * 3. Send to INSERT topic (wait for acknowledgment)
 * 4. Commit consumer offset (via transaction manager)
 */
@Component
public class PaymentRecordConsumer {

    private static final Logger log = LoggerFactory.getLogger(PaymentRecordConsumer.class);
    private static final long SEND_TIMEOUT_SECONDS = 5;

    private final PaymentCorrelationService correlationService;
    private final PaymentRecordProducer producer;
    private final ServiceProperties serviceProperties;
    private final CorrelationMetrics metrics;

    public PaymentRecordConsumer(
            PaymentCorrelationService correlationService,
            PaymentRecordProducer producer,
            ServiceProperties serviceProperties,
            CorrelationMetrics metrics) {
        this.correlationService = correlationService;
        this.producer = producer;
        this.serviceProperties = serviceProperties;
        this.metrics = metrics;
    }

    @KafkaListener(
            topics = "#{@serviceProperties.getAllTopics()}",
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    @Transactional("kafkaTransactionManager")
    public void consume(ConsumerRecord<String, Object> record) {
        String topic = record.topic();
        String serviceName = serviceProperties.getServiceNameByTopic(topic);

        if (serviceName == null) {
            log.error("Unknown topic: {} — no service mapping found, skipping", topic);
            return;
        }

        GenericRecord avroRecord = (GenericRecord) record.value();

        try {
            // 1. Process: assign surrogate key
            String surrogateKey = correlationService.processRecord(avroRecord, serviceName);

            // 2. Send to INSERT topic (within Kafka TX)
            CompletableFuture<?> sendFuture = producer.sendInsertMessage(avroRecord, surrogateKey);

            // 3. Wait for send confirmation
            sendFuture.get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);

            // 4. Offset commits automatically via transaction manager

            log.debug("Processed: topic={}, pkey={}, sk={}",
                    topic, avroRecord.get("pkey"), surrogateKey);

        } catch (Exception e) {
            log.error("Failed to process: topic={}, partition={}, offset={}: {}",
                    topic, record.partition(), record.offset(), e.getMessage(), e);
            throw new RuntimeException("Processing failed for topic=" + topic, e);
        }
    }
}
