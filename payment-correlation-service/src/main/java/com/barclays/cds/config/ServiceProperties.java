package com.barclays.cds.config;

import com.barclays.cds.model.ServiceConfig;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Binds all service configurations from application.properties.
 * Each service defines its Kafka input topic and FK field names.
 */
@Configuration
@ConfigurationProperties(prefix = "payment")
public class ServiceProperties {

    private Map<String, ServiceConfig> services = new HashMap<>();

    public Map<String, ServiceConfig> getServices() {
        return services;
    }

    public void setServices(Map<String, ServiceConfig> services) {
        this.services = services;
    }

    /**
     * Returns all Kafka input topics across all configured services.
     */
    public List<String> getAllTopics() {
        return services.values().stream()
                .map(ServiceConfig::getKafkaInputTopic)
                .collect(Collectors.toList());
    }

    /**
     * Finds the service name (e.g., "BFG") for a given Kafka topic.
     */
    public String getServiceNameByTopic(String topic) {
        for (Map.Entry<String, ServiceConfig> entry : services.entrySet()) {
            if (entry.getValue().getKafkaInputTopic().equals(topic)) {
                return entry.getKey();
            }
        }
        return null;
    }

    /**
     * Returns the service configuration for a given service name.
     */
    public ServiceConfig getServiceConfig(String serviceName) {
        return services.get(serviceName);
    }
}
