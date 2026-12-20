# Spring Boot Kafka Workflow Reliability

Two Spring Boot 4 (Java 25) microservices (`shop-api` and `shop-validator`) demonstrating reliable Kafka event workflows with a Transactional Outbox (`FOR UPDATE SKIP LOCKED`), atomic idempotent inventory reservation (`INSERT ... ON CONFLICT DO NOTHING` + compensating rollbacks), bounded `@RetryableTopic` retries, and Dead-Letter Topic handling.

## Local run

Start PostgreSQL 17, Adminer (`http://localhost:8082`), and Apache Kafka 3.9 (KRaft):

```bash
docker compose up -d
```

Run both services in separate terminals:

```bash
mvn -f shop-api/pom.xml spring-boot:run
mvn -f shop-validator/pom.xml spring-boot:run
```

Submit an order using one of the products seeded by `shop-validator/src/main/resources/data.sql` (`123456789` or `987654321`):

```bash
curl -X POST http://localhost:8080/shop \
  -H "Content-Type: application/json" \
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
