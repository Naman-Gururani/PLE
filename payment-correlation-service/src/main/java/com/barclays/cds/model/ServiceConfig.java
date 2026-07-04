package com.barclays.cds.model;

import java.util.ArrayList;
import java.util.List;

/**
 * Configuration for a single payment processing service.
 * Bound from application.properties via
 * {@link com.barclays.cds.config.ServiceProperties}.
 */
public class ServiceConfig {

    private String kafkaInputTopic;
    private List<String> lfkFields = new ArrayList<>();
    private List<String> rfkFields = new ArrayList<>();
    private List<String> expectedUpstreamServices = new ArrayList<>();

    public String getKafkaInputTopic() {
        return kafkaInputTopic;
    }

    public void setKafkaInputTopic(String kafkaInputTopic) {
        this.kafkaInputTopic = kafkaInputTopic;
    }

    public List<String> getLfkFields() {
        return lfkFields;
    }

    public void setLfkFields(List<String> lfkFields) {
        this.lfkFields = lfkFields;
    }

    public List<String> getRfkFields() {
        return rfkFields;
    }

    public void setRfkFields(List<String> rfkFields) {
        this.rfkFields = rfkFields;
    }

    public List<String> getExpectedUpstreamServices() {
        return expectedUpstreamServices;
    }

    public void setExpectedUpstreamServices(List<String> expectedUpstreamServices) {
        this.expectedUpstreamServices = expectedUpstreamServices;
    }

    @Override
    public String toString() {
        return "ServiceConfig{" +
                "kafkaInputTopic='" + kafkaInputTopic + '\'' +
                ", lfkFields=" + lfkFields +
                ", rfkFields=" + rfkFields +
                ", expectedUpstreamServices=" + expectedUpstreamServices +
                '}';
    }
}
