# Payment Correlation Service

A production-grade Java 21 / Spring Boot 3.2 service that assigns consistent **surrogate keys** across ~40 distributed payment processing systems using **Redis** for state management and **Kafka** for exactly-once data flow.

## Architecture

```
Kafka Input Topics (40 topics × 6 partitions)
    ↓
Java Service (6 K8s pods) — Consumer Group
    ↕
Redis (correlation state — 7-day TTL)
    ↓
Kafka Output Topics (INSERT + UPDATE)
    ↓
Snowpipe → Snowflake
```

## Quick Start (Local Development)

### Prerequisites
- Java 21+
- Docker & Docker Compose
- Gradle 8+ (or use the wrapper)

### 1. Start Infrastructure

```bash
docker-compose up -d
```

This starts:
- **Redis** on `localhost:6379`
- **Kafka** on `localhost:9092`
- **Schema Registry** on `localhost:8081`
- **Kafka UI** on `localhost:8090`

### 2. Register Avro Schemas

Register the output schemas with the Schema Registry:

```bash
# INSERT schema
curl -X POST http://localhost:8081/subjects/payment-record-insert-value/versions \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -d '{"schema": "{\"type\":\"record\",\"name\":\"InsertMessage\",\"namespace\":\"com.company.payment.avro\",\"fields\":[{\"name\":\"surrogate_key\",\"type\":\"string\"},{\"name\":\"pkey\",\"type\":\"string\"},{\"name\":\"lfk\",\"type\":{\"type\":\"array\",\"items\":\"string\"}},{\"name\":\"rfk\",\"type\":{\"type\":\"array\",\"items\":\"string\"}},{\"name\":\"ss\",\"type\":\"string\"},{\"name\":\"event_initiating_timestamp\",\"type\":\"long\"},{\"name\":\"payload\",\"type\":\"string\"}]}"}'

# UPDATE schema
curl -X POST http://localhost:8081/subjects/payment-record-update-value/versions \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -d '{"schema": "{\"type\":\"record\",\"name\":\"UpdateMessage\",\"namespace\":\"com.company.payment.avro\",\"fields\":[{\"name\":\"old_surrogate_key\",\"type\":\"string\"},{\"name\":\"new_surrogate_key\",\"type\":\"string\"}]}"}'
```

### 3. Build & Run

```bash
# Build
./gradlew build -x test

# Run
./gradlew bootRun
```

### 4. Verify

```bash
# Health check
curl http://localhost:8080/actuator/health

# Prometheus metrics
curl http://localhost:8080/actuator/prometheus
```

---

## Configuration

### Adding a New Service

Add to `application.properties`:

```properties
payment.services.NEW_SERVICE.kafka-input-topic=new-service-events
payment.services.NEW_SERVICE.lfk-fields=upstream_ref_field
payment.services.NEW_SERVICE.rfk-fields=downstream_ref_field_1,downstream_ref_field_2
```

No code changes required — the service auto-discovers new topics on restart.

### FK Field Mapping

Each service specifies which **payload JSON fields** contain LFK/RFK values:

| Property | Description | Example |
|----------|-------------|---------|
| `lfk-fields` | Comma-separated payload field names for left foreign keys | `upstream_ref,parent_id` |
| `rfk-fields` | Comma-separated payload field names for right foreign keys | `downstream_ref` |
| `is-first-service` | True if this is the first service in the chain | `true` |
| `can-have-null-fks-initially` | True if initial events may have empty FKs | `true` |

Supports dot-notation for nested fields: `metadata.correlation_id`

---

## Correlation Algorithm

1. **PKEY Check** — Duplicate detection via `pkey:{pkey}:{timestamp}:{ss}`
2. **Upstream Lookup** — My LFK matches upstream's RFK: `rfk:{lfk_value}:{timestamp}`
3. **Downstream Lookup** — My RFK matches downstream's LFK: `lfk:{rfk_value}:{timestamp}`
4. **Assign/Merge** — Use upstream SK (authoritative), merge if conflict, or generate new
5. **Store Indexes** — Pipelined SETEX for all FK/pkey keys + HSET metadata

---

## Redis Key Structure

| Key Pattern | Value | TTL |
|-------------|-------|-----|
| `pkey:{pkey}:{ts}:{ss}` | surrogate_key | 7 days |
| `lfk:{value}:{ts}` | surrogate_key | 7 days |
| `rfk:{value}:{ts}` | surrogate_key | 7 days |
| `sk_meta:{sk}` | HASH: lfks, rfks, pkeys | 7 days |
| `merge:{old_sk}` | new_sk | 7 days |
| `sequence:{YYYYMMDD}` | counter | 30 days |

---

## Kafka Topics

| Topic | Purpose | Key | Value |
|-------|---------|-----|-------|
| `*-events` (40 topics) | Input from each service | — | PaymentRecord (Avro) |
| `payment-records-insert` | New records with SK | surrogate_key | InsertMessage (Avro) |
| `payment-records-update` | SK merge notifications | old_sk | UpdateMessage (Avro) |

---

## Monitoring

### Prometheus Metrics

| Metric | Type | Description |
|--------|------|-------------|
| `payment_records_processed_total` | Counter | Total records processed |
| `payment_merges_performed_total` | Counter | Total merges completed |
| `payment_duplicates_detected_total` | Counter | Duplicate records skipped |
| `payment_orphan_records_total` | Counter | Records with no FK correlation |
| `payment_processing_latency_seconds` | Timer | Processing latency (p50/p95/p99) |
| `payment_merge_latency_seconds` | Timer | Merge operation latency |

### Endpoints

- Health: `GET /actuator/health`
- Prometheus: `GET /actuator/prometheus`
- Info: `GET /actuator/info`

---

## Production Deployment

### Kubernetes

```bash
kubectl apply -f k8s/deployment.yaml
kubectl apply -f k8s/service.yaml
```

6 pods × 40 partitions/pod = 240 total partitions covered.

### Environment Variables

| Variable | Description |
|----------|-------------|
| `SPRING_DATA_REDIS_HOST` | Redis host |
| `SPRING_KAFKA_BOOTSTRAP_SERVERS` | Kafka brokers |
| `SPRING_KAFKA_PRODUCER_TRANSACTIONAL_ID` | Unique per pod (uses HOSTNAME) |
| `SPRING_KAFKA_CONSUMER_PROPERTIES_SCHEMA_REGISTRY_URL` | Schema Registry URL |

---

## Troubleshooting

| Symptom | Cause | Solution |
|---------|-------|----------|
| "Unknown topic" warning | Service not configured | Add service to `application.properties` |
| Merge lock timeout | Concurrent merge on same SK | Check metrics; will auto-retry |
| Redis memory critical | >85% usage | Scale Redis or reduce TTL |
| Orphan records increasing | Late arrivals (>7 days) | Expected; records get new SK |
| Slow processing (>50ms) | Redis/Kafka latency | Check connection pool sizing |

---

## Technology Stack

- **Java 21** (LTS)
- **Spring Boot 3.2** (Spring Kafka, Spring Data Redis)
- **Redis 7** (Lettuce client + Redisson for distributed locks)
- **Kafka** (Confluent Platform 7.5, Avro + Schema Registry)
- **Micrometer + Prometheus** (metrics)
- **SLF4J + Logback** (structured JSON logging)
- **Resilience4j** (circuit breakers, retries)
- **Gradle** (Kotlin DSL)
