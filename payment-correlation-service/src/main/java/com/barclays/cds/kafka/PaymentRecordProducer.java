package com.barclays.cds.kafka;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * Kafka producer for INSERT and UPDATE output topics.
 *
 * INSERT: Full record with assigned surrogate key
 * UPDATE: Only {old_surrogate_key, new_surrogate_key}
 */
@Component
public class PaymentRecordProducer {

    private static final Logger log = LoggerFactory.getLogger(PaymentRecordProducer.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final String insertTopic;
    private final String updateTopic;
    private final Schema insertSchema;
    private final Schema updateSchema;

    public PaymentRecordProducer(
            KafkaTemplate<String, Object> kafkaTemplate,
            @Value("${payment.kafka.topics.insert}") String insertTopic,
            @Value("${payment.kafka.topics.update}") String updateTopic) {
        this.kafkaTemplate = kafkaTemplate;
        this.insertTopic = insertTopic;
        this.updateTopic = updateTopic;
        this.insertSchema = buildInsertSchema();
        this.updateSchema = buildUpdateSchema();
    }

    /**
     * Sends an INSERT message with the assigned surrogate key.
     */
    public CompletableFuture<SendResult<String, Object>> sendInsertMessage(
            GenericRecord sourceRecord, String surrogateKey) {

        GenericRecord insertRecord = new GenericData.Record(insertSchema);
        insertRecord.put("surrogate_key", surrogateKey);
        insertRecord.put("pkey", safeString(sourceRecord.get("pkey")));
        insertRecord.put("lfk", safeList(sourceRecord.get("lfk")));
        insertRecord.put("rfk", safeList(sourceRecord.get("rfk")));
        insertRecord.put("ss", safeString(sourceRecord.get("ss")));
        insertRecord.put("event_initiating_timestamp", sourceRecord.get("event_initiating_timestamp"));
        insertRecord.put("payload", safeString(sourceRecord.get("payload")));

        CompletableFuture<SendResult<String, Object>> future =
                kafkaTemplate.send(insertTopic, surrogateKey, insertRecord);

        future.whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("Failed to send INSERT: sk={}, pkey={}", surrogateKey,
                        sourceRecord.get("pkey"), ex);
            } else {
                log.debug("Sent INSERT: sk={}, partition={}, offset={}",
                        surrogateKey,
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            }
        });

        return future;
    }

    /**
     * Sends an UPDATE message containing only the old and new surrogate keys.
     */
    public CompletableFuture<SendResult<String, Object>> sendUpdateMessage(
            String oldSk, String newSk) {

        GenericRecord updateRecord = new GenericData.Record(updateSchema);
        updateRecord.put("old_surrogate_key", oldSk);
        updateRecord.put("new_surrogate_key", newSk);

        CompletableFuture<SendResult<String, Object>> future =
                kafkaTemplate.send(updateTopic, oldSk, updateRecord);

        future.whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("Failed to send UPDATE: {} → {}", oldSk, newSk, ex);
            } else {
                log.info("Sent UPDATE: {} → {}, partition={}, offset={}",
                        oldSk, newSk,
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            }
        });

        return future;
    }

    private Schema buildInsertSchema() {
        String schemaJson = """
                {
                  "type": "record",
                  "name": "InsertMessage",
                  "namespace": "com.barclays.cds.avro",
                  "fields": [
                    {"name": "surrogate_key", "type": "string"},
                    {"name": "pkey", "type": "string"},
                    {"name": "lfk", "type": {"type": "array", "items": "string"}},
                    {"name": "rfk", "type": {"type": "array", "items": "string"}},
                    {"name": "ss", "type": "string"},
                    {"name": "event_initiating_timestamp", "type": "long"},
                    {"name": "payload", "type": "string"}
                  ]
                }
                """;
        return new Schema.Parser().parse(schemaJson);
    }

    private Schema buildUpdateSchema() {
        String schemaJson = """
                {
                  "type": "record",
                  "name": "UpdateMessage",
                  "namespace": "com.barclays.cds.avro",
                  "fields": [
                    {"name": "old_surrogate_key", "type": "string"},
                    {"name": "new_surrogate_key", "type": "string"}
                  ]
                }
                """;
        return new Schema.Parser().parse(schemaJson);
    }

    private String safeString(Object value) {
        return value != null ? value.toString() : "";
    }

    @SuppressWarnings("unchecked")
    private List<String> safeList(Object value) {
        if (value == null) {
            return new ArrayList<>();
        }
        if (value instanceof Collection) {
            List<String> result = new ArrayList<>();
            for (Object item : (Collection<?>) value) {
                result.add(item != null ? item.toString() : "");
            }
            return result;
        }
        return new ArrayList<>();
    }
}
