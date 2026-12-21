# Resilient Event-Driven Workflows with Spring Boot, Kafka, Debezium & RabbitMQ

Four Spring Boot 4.2 (Java 25) microservices demonstrating production-grade reliability patterns across **Apache Kafka 3.9**, **Debezium Server 3.0**, **RabbitMQ 4**, and **PostgreSQL 17**.

## Blog Series

1. **Part 1 — Kafka Core Reliability:** Transactional Outbox (`FOR UPDATE SKIP LOCKED`), atomic `processed_events` deduplication, deadlock-safe inventory reservation, and bounded `@RetryableTopic` + DLT handling ([Tag `part-1`](https://github.com/metiago/spring-kafka-resilient-outbox/releases/tag/part-1)).
2. **Part 2 — Edge Idempotency & Money Movement:** HTTP `Idempotency-Key` protection, `shop-payment` Double-Entry Ledger with sorted row locks, and choreographed Saga inventory compensation ([Tag `part-2`](https://github.com/metiago/spring-kafka-resilient-outbox/releases/tag/part-2)).
3. **Part 3 — DLT Operations, CDC & RabbitMQ:** Auditable `/admin/dlt` redrive/discard API, optional Debezium WAL streaming, and standalone `shop-rabbitmq` Quorum Queue implementation ([Tag `part-3`](https://github.com/metiago/spring-kafka-resilient-outbox/releases/tag/part-3)).

## Modules

* **`shop-api` (port `8080`):** Order entry point with HTTP `Idempotency-Key`, Transactional Outbox (polling or Debezium CDC), status listener, and `/admin/dlt` recovery endpoints.
* **`shop-validator` (port `8081`):** Idempotent inventory reservation, compensating stock rollback on payment failure, and `/admin/dlt` recovery endpoints.
* **`shop-payment` (port `8083`):** Zero-sum Double-Entry Ledger settlement with pessimistic sorted account locking.
* **`shop-rabbitmq` (port `8084`):** Standalone proof using RabbitMQ 4 Quorum Queues, publisher confirms, native DLX/TTL delayed retries, and `x-death` retry bounds.

## Local Run Modes

### Mode A: Full Kafka Saga (Default Polling Outbox)
```bash
docker compose up -d
mvn -f shop-api/pom.xml spring-boot:run
mvn -f shop-validator/pom.xml spring-boot:run
mvn -f shop-payment/pom.xml spring-boot:run
```

### Mode B: Kafka Saga with Debezium CDC
```bash
docker compose --profile cdc up -d
mvn -f shop-api/pom.xml spring-boot:run -Dspring-boot.run.profiles=cdc
mvn -f shop-validator/pom.xml spring-boot:run
mvn -f shop-payment/pom.xml spring-boot:run
```

### Mode C: Standalone RabbitMQ Quorum Queues
```bash
docker compose --profile rabbitmq up -d
mvn -f shop-rabbitmq/pom.xml spring-boot:run
```

## Integration Tests & Formatting

```bash
mvn test
mvn spotless:check
```
