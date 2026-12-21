# Spring Boot Kafka Workflow Reliability

Three Spring Boot 4 (Java 25) microservices (`shop-api`, `shop-validator`, and `shop-payment`) demonstrating reliable Kafka event workflows with HTTP `Idempotency-Key` protection, a Transactional Outbox (`FOR UPDATE SKIP LOCKED`), atomic idempotent inventory reservation (`INSERT ... ON CONFLICT DO NOTHING`), a Double-Entry Ledger payment engine with sorted row-level locking (`SELECT ... FOR UPDATE`), choreographed Saga compensation on payment failure, bounded `@RetryableTopic` retries, and Dead-Letter Topic handling.

## Local run

Start PostgreSQL 17, Adminer (`http://localhost:8082`), and Apache Kafka 3.9 (KRaft):

```bash
docker compose up -d
```

Run all three services in separate terminals:

```bash
mvn -f shop-api/pom.xml spring-boot:run
mvn -f shop-validator/pom.xml spring-boot:run
mvn -f shop-payment/pom.xml spring-boot:run
```

Submit an order using one of the products seeded by `shop-validator/src/main/resources/data.sql` (`123456789` or `987654321`) and accounts seeded by `shop-payment/src/main/resources/data.sql` (`buyer-123` with balance `500.0000`, or `buyer-broke` with balance `10.0000` to trigger Saga compensation):

```bash
curl -X POST http://localhost:8080/shop \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: order-001" \
  -d '{
    "buyerIdentifier": "buyer-123",
    "items": [
      {
        "productIdentifier": "123456789",
        "amount": 2,
        "price": 49.90
      }
    ]
  }'
```

Inspect order statuses:

```bash
curl http://localhost:8080/shop
```

## Integration tests

Requires Docker (for PostgreSQL Testcontainers; Kafka runs embedded via `spring-kafka-test`):

```bash
mvn test
```

Check code formatting (Palantir Java Format via Spotless):

```bash
mvn spotless:check
```
