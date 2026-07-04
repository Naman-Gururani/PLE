package com.barclays.cds.service;

import com.barclays.cds.config.ServiceProperties;
import com.barclays.cds.model.ServiceConfig;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.avro.generic.GenericRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Extracts LFK and RFK values from Avro GenericRecords based on
 * per-service field configuration.
 *
 * Each service defines which payload fields map to LFKs and RFKs.
 * The payload is a JSON string; field names can use dot-notation
 * for nested access (e.g., "metadata.correlation_id").
 */
@Service
public class FieldExtractionService {

    private static final Logger log = LoggerFactory.getLogger(FieldExtractionService.class);

    private final ServiceProperties serviceProperties;
    private final ObjectMapper objectMapper;

    public FieldExtractionService(ServiceProperties serviceProperties) {
        this.serviceProperties = serviceProperties;
        this.objectMapper = new ObjectMapper();
    }

    /**
     * Extracts LFK values from the record's payload based on configured field names.
     */
    public List<String> extractLfks(GenericRecord record, String serviceName) {
        ServiceConfig config = serviceProperties.getServiceConfig(serviceName);
        if (config == null || config.getLfkFields().isEmpty()) {
            return Collections.emptyList();
        }
        return extractFieldValues(record, config.getLfkFields(), serviceName);
    }

    /**
     * Extracts RFK values from the record's payload based on configured field names.
     */
    public List<String> extractRfks(GenericRecord record, String serviceName) {
        ServiceConfig config = serviceProperties.getServiceConfig(serviceName);
        if (config == null || config.getRfkFields().isEmpty()) {
            return Collections.emptyList();
        }
        return extractFieldValues(record, config.getRfkFields(), serviceName);
    }

    private List<String> extractFieldValues(GenericRecord record, List<String> fieldNames, String serviceName) {
        List<String> values = new ArrayList<>();

        Object payloadObj = record.get("payload");
        if (payloadObj == null) {
            log.warn("Null payload for service={}, pkey={}", serviceName, record.get("pkey"));
            return values;
        }
        String payloadStr = payloadObj.toString();

        try {
            JsonNode payloadNode = objectMapper.readTree(payloadStr);

            for (String fieldName : fieldNames) {
                if (fieldName == null || fieldName.isBlank()) {
                    continue;
                }

                String value = extractNestedField(payloadNode, fieldName);
                if (value != null && !value.isBlank()) {
                    values.add(value.trim());
                }
            }
        } catch (Exception e) {
            log.error("Failed to parse payload JSON for service={}, pkey={}: {}",
                    serviceName, record.get("pkey"), e.getMessage());
        }

        return values;
    }

    /**
     * Extracts a field value supporting dot-notation for nested access.
     * Examples: "transaction_id" (root), "metadata.correlation_id" (nested)
     */
    private String extractNestedField(JsonNode node, String fieldPath) {
        String[] parts = fieldPath.split("\\.");
        JsonNode current = node;

        for (String part : parts) {
            if (current == null || current.isNull()) {
                return null;
            }
            current = current.get(part);
        }

        if (current == null || current.isNull()) {
            return null;
        }

        return current.asText();
    }
}
