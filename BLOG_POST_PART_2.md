---
title: "Hardening the Edge and Money Movement: Idempotency Keys, Double-Entry Ledgers, and Compensating Sagas"
date: 2026-12-21
tags: ["engineering", "java", "kafka", "spring-boot", "distributed-systems", "payments"]
author: Tiago
---

In [Part 1](https://github.com/metiago/spring-kafka-resilient-outbox/tree/part-1) (*Why Basic Kafka Workflows Break Under Retries, Replays, and Duplicate Events*), we hardened the internal Kafka boundary between two services: `shop-api` and `shop-validator`. A Transactional Outbox (`FOR UPDATE SKIP LOCKED`) eliminated the dual-write gap on the producer side, an atomic `processed_events` claim plus conditional SQL updates made inventory reservation idempotent, and `@RetryableTopic` with Dead-Letter Topics stopped poison pills from wedging partitions.

That gave us reliable internal delivery, but two glaring gaps remained:

1. **The HTTP edge was still unprotected.** Kafka deduplication only recognizes duplicate `eventId`s. If a client timed out waiting for `POST /shop` and retried, `shop-api` minted a brand-new order UUID and a brand-new `eventId`—which the rest of the pipeline happily treated as a second valid purchase.
2. **The workflow stopped at inventory reservation.** Real commerce moves money, and money movement breaks immediately if you treat balances as mutable counters or assume a downstream charge can never fail after stock is already reserved.

In this second post, we expand the same codebase—[`spring-kafka-resilient-outbox`](https://github.com/metiago/spring-kafka-resilient-outbox/tree/part-2) (tag `part-2`), running on **Java 25**, **Spring Boot 4.2**, **PostgreSQL 17**, and **Apache Kafka 3.9**—by adding a third microservice, **`shop-payment`** (port `8083`), and fixing three new failure modes:

- **Duplicate HTTP requests and concurrent edge races** in `shop-api` (port `8080`)
- **Mutable balance corruption and account-locking deadlocks** in `shop-payment` (port `8083`)
- **Leaked inventory and stuck orders when payment fails** across `shop-payment` and `shop-validator` (port `8081`)

---

## Architecture

Each microservice owns its own isolated PostgreSQL database (`shop_api`, `shop_validator`, and `shop_payment`). Instead of `shop-validator` declaring an order `SUCCESS` directly, it now publishes `STOCK_RESERVED` to `SHOP_STOCK_RESERVED_TOPIC`, handing off to `shop-payment`. If settlement succeeds, `shop-payment` emits `SUCCESS` to `SHOP_TOPIC_EVENT`. If settlement fails (e.g., insufficient funds), `shop-payment` emits `PAYMENT_FAILED` to `SHOP_PAYMENT_FAILED_TOPIC`, triggering a compensating inventory rollback in `shop-validator` before settling the order as `ERROR` in `shop-api`.

```mermaid
sequenceDiagram
    autonumber
    participant Client
    participant API as shop-api (8080)
    participant DB as PostgreSQL (3 DBs)
    participant Kafka
    participant Validator as shop-validator (8081)
    participant Payment as shop-payment (8083)

    Client->>API: POST /shop (Idempotency-Key + JSON payload)
    API->>DB: TX: claim idempotency_keys (IN_PROGRESS), save shop (PENDING) + outbox_events, mark COMPLETED
    DB-->>API: Commit
    API-->>Client: 200 OK (PENDING order JSON)

    loop OutboxPoller (FOR UPDATE SKIP LOCKED)
        API->>DB: Lock unpublished outbox_events
        API->>Kafka: Publish SHOP_TOPIC (sync .get())
        API->>DB: Mark outbox row published = true
    end

    Kafka->>Validator: Consume SHOP_TOPIC
    Validator->>DB: TX: claim eventId in processed_events and decrement stock (sorted productIdentifier)

    alt Stock insufficient
        Validator->>Kafka: Publish ERROR to SHOP_TOPIC_EVENT (sync .get())
        Validator->>DB: Commit
        Kafka->>API: Consume SHOP_TOPIC_EVENT (ERROR)
        API->>DB: Transition PENDING to ERROR
    else Stock reserved
        Validator->>Kafka: Publish STOCK_RESERVED (fresh eventId) to SHOP_STOCK_RESERVED_TOPIC (sync .get())
        Validator->>DB: Commit

        Kafka->>Payment: Consume SHOP_STOCK_RESERVED_TOPIC
        Payment->>DB: TX: claim eventId and SELECT ... FOR UPDATE (sorted buyer + MERCHANT_ESCROW)

        alt Happy Path: Sufficient funds (buyer-123)
            Payment->>DB: Debit buyer, credit MERCHANT_ESCROW, insert ledger_transactions + zero-sum ledger_entries
            Payment->>Kafka: Publish SUCCESS to SHOP_TOPIC_EVENT (sync .get())
            Payment->>DB: Commit
            Kafka->>API: Consume SHOP_TOPIC_EVENT (SUCCESS)
            API->>DB: Transition PENDING to SUCCESS
        else Compensation Path: Insufficient funds (buyer-broke)
            Note over Payment,DB: Balances and ledger remain untouched
            Payment->>Kafka: Publish PAYMENT_FAILED to SHOP_PAYMENT_FAILED_TOPIC (sync .get())
            Payment->>DB: Commit
            Kafka->>Validator: Consume SHOP_PAYMENT_FAILED_TOPIC (PaymentFailedListener)
            Validator->>DB: TX: claim COMPENSATE:{eventId} in processed_events and increment stock (sorted)
            Validator->>Kafka: Publish ERROR to SHOP_TOPIC_EVENT (sync .get())
            Validator->>DB: Commit
            Kafka->>API: Consume SHOP_TOPIC_EVENT (ERROR)
            API->>DB: Transition PENDING to ERROR
        end
    end
```

---

## Failure Mode 1: Duplicate HTTP Requests & Race Conditions at the Edge (`shop-api`)

### What Was Broken

Part 1's `processed_events` table only catches redeliveries of the **same** Kafka event. It cannot stop duplicate orders created before Kafka ever sees the message.

Consider the classic timeout failure at the API boundary:

1. The client sends `POST /shop`.
2. `shop-api` generates `identifier = UUID.randomUUID()`, persists the `PENDING` order and its `outbox_events` row, and commits to PostgreSQL.
3. The network drops (load balancer timeout, mobile disconnect, proxy reset) before the `200 OK` reaches the client.
4. The client retries the exact same `POST /shop`.
5. `shop-api` generates a **second** order `identifier` and a **second** `eventId`.

Downstream, `shop-validator` and `shop-payment` see two completely distinct `eventId`s. Both reserve stock. Both charge the customer.

The same flaw hits under concurrency: a user double-clicking "Buy" or a client retrying aggressively sends two identical requests in the same millisecond. A naive `SELECT` followed by `INSERT` lets both threads pass the existence check before either commits, creating two orders anyway.

### How It Was Fixed

We enforce client-supplied **`Idempotency-Key`** semantics backed by PostgreSQL's primary-key uniqueness in `shop-api/src/main/resources/schema.sql`:

```sql
create table if not exists idempotency_keys (
    idempotency_key varchar(128) primary key,
    request_hash varchar(64) not null,
    status varchar(20) not null,
    response_status int,
    response_body text,
    created_at timestamptz not null default now(),
    expires_at timestamptz not null
);
```

Instead of checking first and inserting later, `IdempotencyKeyRepository` atomically claims the key with `INSERT ... ON CONFLICT DO NOTHING`:

```java
public interface IdempotencyKeyRepository extends JpaRepository<IdempotencyKey, String> {

    @Modifying
    @Query(
            value = "insert into idempotency_keys (idempotency_key, request_hash, status, created_at, expires_at)"
                    + " values (:key, :requestHash, 'IN_PROGRESS', now(), :expiresAt)"
                    + " on conflict (idempotency_key) do nothing",
            nativeQuery = true)
    int claim(
            @Param("key") String key, @Param("requestHash") String requestHash, @Param("expiresAt") Instant expiresAt);

    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
            value = "update idempotency_keys set status = 'COMPLETED', response_status = :responseStatus,"
                    + " response_body = :responseBody where idempotency_key = :key",
            nativeQuery = true)
    int markCompleted(
            @Param("key") String key,
            @Param("responseStatus") int responseStatus,
            @Param("responseBody") String responseBody);
}
```

How PostgreSQL handles the race is what makes this solid: if Thread A and Thread B call `claim("order-001", ...)` in the same millisecond, Thread A inserts the uncommitted row and holds a lock on the primary-key index entry. Thread B **blocks on the PK index** until Thread A finishes:

- If Thread A **commits**, Thread B's `ON CONFLICT DO NOTHING` returns `0`. Thread B immediately reads Thread A's committed `COMPLETED` row and replays the exact same response.
- If Thread A **rolls back**, the `IN_PROGRESS` row disappears with it, and Thread B's `claim` returns `1` and processes the order cleanly.

At the HTTP boundary, `ShopController` extracts the `Idempotency-Key` header and returns the raw JSON body directly so replayed responses are byte-for-byte identical to the original response:

```java
@PostMapping(produces = MediaType.APPLICATION_JSON_VALUE)
public ResponseEntity<String> saveShop(
        @RequestHeader(value = IDEMPOTENCY_KEY_HEADER, required = false) String idempotencyKey,
        @RequestBody ShopDTO request) {
    ShopService.OrderResponse response = shopService.saveShop(idempotencyKey, request);
    return ResponseEntity.status(response.status())
            .contentType(MediaType.APPLICATION_JSON)
            .body(response.body());
}
```

Inside `ShopService.saveShop`, claiming the key, hashing the canonical request payload (SHA-256), persisting `Shop` + `OutboxEvent`, and marking the key `COMPLETED` all happen inside a **single `@Transactional` boundary**:

```java
@Transactional
public OrderResponse saveShop(String idempotencyKey, ShopDTO request) {
    if (request == null || request.items() == null || request.items().isEmpty()) {
        throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "An order needs at least one item");
    }

    if (idempotencyKey == null || idempotencyKey.isBlank()) {
        String payload = persistShopAndOutbox(request);
        return new OrderResponse(HttpStatus.OK.value(), payload);
    }

    if (idempotencyKey.length() > MAX_KEY_LENGTH) {
        throw new ResponseStatusException(
                HttpStatus.BAD_REQUEST, "Idempotency-Key exceeds maximum length of " + MAX_KEY_LENGTH);
    }

    String requestHash = hashCanonicalRequest(request);
    Instant expiresAt = Instant.now().plus(idempotencyTtl);

    int claimed = idempotencyKeyRepository.claim(idempotencyKey, requestHash, expiresAt);
    if (claimed == 0) {
        IdempotencyKey existing = idempotencyKeyRepository
                .findById(idempotencyKey)
                .orElseThrow(() -> new ResponseStatusException(
                        HttpStatus.CONFLICT, "Idempotency-Key is currently being processed"));

        if (IdempotencyStatus.IN_PROGRESS.equals(existing.getStatus())) {
            throw new ResponseStatusException(
                    HttpStatus.CONFLICT, "A request with this Idempotency-Key is already in progress");
        }

        if (!existing.getRequestHash().equals(requestHash)) {
            throw new ResponseStatusException(
                    HttpStatus.valueOf(422), "Idempotency-Key was already used with a different request payload");
        }

        int responseStatus =
                existing.getResponseStatus() != null ? existing.getResponseStatus() : HttpStatus.OK.value();
        return new OrderResponse(responseStatus, existing.getResponseBody());
    }

    String payload = persistShopAndOutbox(request);
    idempotencyKeyRepository.markCompleted(idempotencyKey, HttpStatus.OK.value(), payload);
    return new OrderResponse(HttpStatus.OK.value(), payload);
}
```

And payload hashing runs over the canonicalized `ShopDTO` serialization so whitespace or JSON field ordering differences in the raw HTTP body do not cause false mismatches, while any actual change to buyer, product, quantity, or price produces a different SHA-256 digest:

```java
private String hashCanonicalRequest(ShopDTO request) {
    String canonicalJson = objectMapper.writeValueAsString(request);
    try {
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        byte[] hash = digest.digest(canonicalJson.getBytes(StandardCharsets.UTF_8));
        return HexFormat.of().formatHex(hash);
    } catch (NoSuchAlgorithmException e) {
        throw new IllegalStateException("SHA-256 algorithm unavailable", e);
    }
}
```

Every edge case maps to an explicit HTTP contract:

- **Same key + same payload (already `COMPLETED`)** -> `200 OK` with cached `response_body` (no duplicate order or outbox row).
- **Same key + still `IN_PROGRESS`** (e.g., an explicitly persisted in-flight record) -> `409 Conflict` so the client knows to retry later.
- **Same key + different payload** -> `422 Unprocessable Entity`, preventing accidental key reuse from silently returning an unrelated order.

---

## Failure Mode 2: Mutable Balance Updates & Deadlocks in Payment Settlement (`shop-payment`)

### What Was Broken

The fastest way to build a payment service—and the fastest way to lose an audit—is storing a single mutable `balance` column and running:

```sql
update accounts set balance = balance - :amount where account_id = :buyer;
update accounts set balance = balance + :amount where account_id = 'MERCHANT_ESCROW';
```

That breaks in three ways under production load:

1. **No immutable audit trail.** Overwriting `balance` destroys history. If an account is off by `49.90`, you cannot reconstruct which order debited it, whether a credit matched every debit, or whether a replay applied the charge twice.
2. **Deadlocks under concurrency.** If two transactions lock accounts in inconsistent order (Transaction 1 locks `account-A` then waits for `account-B`, while Transaction 2 locks `account-B` then waits for `account-A`), PostgreSQL aborts one with a deadlock error.
3. **Negative balances and floating-point drift.** Without exact decimal arithmetic (`BigDecimal` + `numeric(19, 4)`) and a database-level `CHECK (balance >= 0)` guard, rounding errors or missed application checks can silently overdraw accounts.

### How It Was Fixed

`shop-payment` implements a **Double-Entry Ledger** in `shop-payment/src/main/resources/schema.sql`:

```sql
create table if not exists processed_events (
    event_id varchar(64) primary key,
    processed_at timestamptz not null default now()
);

create table if not exists accounts (
    account_id varchar(64) primary key,
    currency varchar(3) not null default 'BRL',
    balance numeric(19, 4) not null default 0,
    created_at timestamptz not null default now(),
    constraint balance_non_negative check (balance >= 0)
);

create table if not exists ledger_transactions (
    transaction_id uuid primary key,
    event_id varchar(64) not null unique,
    reference_id varchar(64) not null,
    description varchar(255),
    created_at timestamptz not null default now()
);

create table if not exists ledger_entries (
    entry_id uuid primary key,
    transaction_id uuid not null references ledger_transactions(transaction_id),
    account_id varchar(64) not null references accounts(account_id),
    direction varchar(6) not null check (direction in ('DEBIT', 'CREDIT')),
    amount numeric(19, 4) not null check (amount > 0),
    created_at timestamptz not null default now()
);
```

Notice the layered invariants enforced directly by PostgreSQL:

- `accounts.balance` uses `numeric(19, 4)` with `CHECK (balance >= 0)`—the database rejects any negative balance even if application code has a bug.
- `ledger_transactions.event_id` has a `UNIQUE` constraint, backing up `processed_events` so the same payment event can never post two ledger transactions.
- `ledger_entries` is append-only: every settlement writes one `DEBIT` row (buyer) and one `CREDIT` row (`MERCHANT_ESCROW`) with strictly positive `amount` values (`CHECK (amount > 0)`), keeping `SUM(CREDIT) - SUM(DEBIT) = 0` for every transaction.

To prevent deadlocks, `AccountRepository` acquires pessimistic row locks (`SELECT ... FOR UPDATE`):

```java
public interface AccountRepository extends JpaRepository<Account, String> {

    @Query(value = "select * from accounts where account_id = :accountId for update", nativeQuery = true)
    Optional<Account> findByIdForUpdate(@Param("accountId") String accountId);
}
```

And `LedgerPaymentService.settlePayment` always sorts the participating `accountId`s lexicographically before locking them, computes the total in `BigDecimal`, validates sufficient funds while holding the row locks, updates the materialized balances, and appends the zero-sum ledger entries atomically:

```java
@Transactional
public boolean settlePayment(ShopDTO shop) {
    String buyerAccountId = shop.buyerIdentifier();
    if (buyerAccountId == null || buyerAccountId.isBlank() || MERCHANT_ESCROW_ACCOUNT.equals(buyerAccountId)) {
        LOGGER.warn("Invalid buyer identifier [{}] for order [{}]", buyerAccountId, shop.identifier());
        return false;
    }

    BigDecimal totalAmount = calculateTotalAmount(shop);
    if (totalAmount == null || totalAmount.compareTo(BigDecimal.ZERO) <= 0) {
        LOGGER.warn("Invalid order total [{}] for order [{}]", totalAmount, shop.identifier());
        return false;
    }

    List<String> sortedAccountIds =
            Stream.of(buyerAccountId, MERCHANT_ESCROW_ACCOUNT).sorted().toList();

    Account first =
            accountRepository.findByIdForUpdate(sortedAccountIds.get(0)).orElse(null);
    Account second =
            accountRepository.findByIdForUpdate(sortedAccountIds.get(1)).orElse(null);

    Account buyer = buyerAccountId.equals(sortedAccountIds.get(0)) ? first : second;
    Account escrow = MERCHANT_ESCROW_ACCOUNT.equals(sortedAccountIds.get(0)) ? first : second;

    if (buyer == null) {
        LOGGER.warn("Buyer account [{}] not found for order [{}]", buyerAccountId, shop.identifier());
        return false;
    }
    if (escrow == null) {
        throw new IllegalStateException("Merchant escrow account [" + MERCHANT_ESCROW_ACCOUNT + "] does not exist");
    }

    if (buyer.getBalance().compareTo(totalAmount) < 0) {
        LOGGER.info(
                "Insufficient funds for buyer [{}] on order [{}]: balance={}, required={}",
                buyerAccountId,
                shop.identifier(),
                buyer.getBalance(),
                totalAmount);
        return false;
    }

    buyer.debit(totalAmount);
    escrow.credit(totalAmount);
    accountRepository.save(buyer);
    accountRepository.save(escrow);

    LedgerTransaction transaction = new LedgerTransaction(
            UUID.randomUUID(), shop.eventId(), shop.identifier(), "Payment for order " + shop.identifier());
    ledgerTransactionRepository.saveAndFlush(transaction);

    LedgerEntry debitEntry = new LedgerEntry(
            UUID.randomUUID(),
            transaction.getTransactionId(),
            buyer.getAccountId(),
            LedgerDirection.DEBIT,
            totalAmount);

    LedgerEntry creditEntry = new LedgerEntry(
            UUID.randomUUID(),
            transaction.getTransactionId(),
            escrow.getAccountId(),
            LedgerDirection.CREDIT,
            totalAmount);

    ledgerEntryRepository.saveAll(List.of(debitEntry, creditEntry));
    return true;
}
```

The Kafka listener in `shop-payment` (`ReceiveKafkaMessage.listenStockReserved`) wraps the entire flow in one `@Transactional` method: it claims `shop.eventId()` in `processed_events` (`INSERT ... ON CONFLICT DO NOTHING`), invokes `ledgerPaymentService.settlePayment(shop)`, and synchronously publishes the outcome (`SUCCESS` to `SHOP_TOPIC_EVENT`, or `PAYMENT_FAILED` to `SHOP_PAYMENT_FAILED_TOPIC`) via `kafka.send(...).get()`. If Kafka fails to acknowledge the event, the entire database transaction—including the `processed_events` claim, balance updates, and ledger rows—rolls back, and `@RetryableTopic` retries cleanly.

---

## Failure Mode 3: Distributed Saga Leaks When Payment Fails (`shop-validator` + `shop-payment`)

### What Was Broken

Once `shop-validator` commits its stock decrement and emits `STOCK_RESERVED`, its local database transaction is over. There is no distributed 2PC rollback across `shop_validator` and `shop_payment`.

Now trace what happens when `buyer-broke` (seeded with `10.0000` BRL) orders `3 x 25.00` (`75.0000` BRL) of product `987654321`:

1. `shop-api` persists the order as `PENDING` and publishes to `SHOP_TOPIC`.
2. `shop-validator` decrements `987654321` by `3`, commits, and publishes `STOCK_RESERVED` to `SHOP_STOCK_RESERVED_TOPIC`.
3. `shop-payment` locks `MERCHANT_ESCROW` and `buyer-broke`, sees `10.0000 < 75.0000`, and refuses the charge.

Without a compensating step, those 3 units of inventory stay locked forever—a **Saga leak**—and the order in `shop-api` remains stuck in `PENDING` indefinitely.

### How It Was Fixed

When `settlePayment(shop)` returns `false`, `shop-payment` leaves balances and ledger tables untouched and publishes a `PAYMENT_FAILED` event (carrying the order's `items`) to `SHOP_PAYMENT_FAILED_TOPIC`.

In `shop-validator`, `PaymentFailedListener` consumes `SHOP_PAYMENT_FAILED_TOPIC` and executes the compensating transaction:

```java
@RetryableTopic(
        attempts = "${shop.retry.attempts:4}",
        backOff =
                @BackOff(
                        delayString = "${shop.retry.delay:1000}",
                        multiplier = 2.0,
                        maxDelayString = "${shop.retry.max-delay:10000}"))
@KafkaListener(topics = ReceiveKafkaMessage.PAYMENT_FAILED_TOPIC, groupId = "shop-validator")
@Transactional
public void listenPaymentFailed(ShopDTO shop) {
    if (shop.eventId() == null) {
        LOGGER.info("Skipping payment-failed event with missing eventId for order [{}]", shop.identifier());
        return;
    }

    String compensationKey = ReceiveKafkaMessage.COMPENSATION_PREFIX + shop.eventId();
    if (processed.existsById(compensationKey) || processed.claim(compensationKey) == 0) {
        LOGGER.info("Skipping duplicate compensation event: {}", compensationKey);
        return;
    }

    if (shop.items() != null) {
        shop.items().stream()
                .sorted(Comparator.comparing(ShopItemDTO::productIdentifier))
                .forEach(item -> {
                    if (item.amount() != null && item.amount() > 0) {
                        products.incrementStock(item.productIdentifier(), item.amount());
                    }
                });
    }

    LOGGER.info(
            "Compensated inventory for order [{}] (payment-failed event {}); publishing ERROR to [{}]",
            shop.identifier(),
            shop.eventId(),
            ReceiveKafkaMessage.EVENT_TOPIC);

    var result = new ShopDTO(
            UUID.randomUUID().toString(),
            shop.identifier(),
            shop.dateShop(),
            ReceiveKafkaMessage.ERROR,
            shop.buyerIdentifier(),
            shop.items());

    try {
        kafka.send(ReceiveKafkaMessage.EVENT_TOPIC, shop.identifier(), result)
                .get();
    } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(
                "Interrupted while publishing compensation ERROR for event " + shop.eventId(), e);
    } catch (ExecutionException e) {
        throw new IllegalStateException(
                "Broker did not acknowledge compensation ERROR for event " + shop.eventId(), e.getCause());
    }
}
```

Three small details here prevent subtle bugs that bite real systems:

1. **Namespaced compensation idempotency (`COMPENSATE:<eventId>`).** Compensations must be just as idempotent as forward reservations—if Kafka redelivers `PAYMENT_FAILED`, you must not restock the same 3 units twice and invent phantom inventory. Prefixing the key with `COMPENSATE:` in `processed_events` guarantees the compensation claim can never collide with the original reservation's `eventId` row, even if a failure event ever reuses an upstream `eventId`.
2. **Sorted `productIdentifier` locking.** `PaymentFailedListener` sorts items by `productIdentifier` before calling `products.incrementStock(...)`—the exact same lock order used by `ReceiveKafkaMessage.reserveAllItems`. That guarantees a concurrent reservation and a concurrent compensation on the same multi-item order cannot deadlock on `product` rows.
3. **Synchronous broker acknowledgment (`.get()`) inside `@Transactional`.** The stock restoration and `COMPENSATE:<eventId>` claim only commit after Kafka acknowledges the `ERROR` event on `SHOP_TOPIC_EVENT`. `shop-api` then consumes `ERROR` and transitions the order from `PENDING` to `ERROR` (ignoring any duplicate or out-of-order terminal replays).

---

## Testing End-to-End

### Running Locally with `curl`

Start PostgreSQL 17 (which initializes `shop_api`, `shop_validator`, and `shop_payment` via `docker/postgres-init/01-databases.sql`), Adminer (`http://localhost:8082`), and Apache Kafka 3.9:

```bash
docker compose up -d
```

Start all three services in separate terminals:

```bash
mvn -f shop-api/pom.xml spring-boot:run
mvn -f shop-validator/pom.xml spring-boot:run
mvn -f shop-payment/pom.xml spring-boot:run
```

On startup, `data.sql` seeds products `123456789` (stock `100`) and `987654321` (stock `200`) in `shop_validator`, plus accounts `buyer-123` (`500.0000` BRL), `buyer-broke` (`10.0000` BRL), and `MERCHANT_ESCROW` (`0.0000` BRL) in `shop_payment`.

#### 1. Happy-path order with `Idempotency-Key` and `buyer-123`

```bash
curl -i -X POST http://localhost:8080/shop \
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

This returns `200 OK` immediately with `status: "PENDING"` and a generated `identifier`. A second later, after `OutboxPoller`, `shop-validator`, and `shop-payment` finish the workflow, query `GET /shop`:

```bash
curl -s http://localhost:8080/shop | jq
```

The order is now `SUCCESS`. In PostgreSQL, product `123456789` is down to `98`, `buyer-123` is `400.2000`, `MERCHANT_ESCROW` is `99.8000`, and `ledger_entries` holds two balanced rows (`DEBIT 99.8000` and `CREDIT 99.8000`).

#### 2. Replaying the same `Idempotency-Key` vs. mutating the payload

Replay the exact same request:

```bash
curl -i -X POST http://localhost:8080/shop \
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

You get `200 OK` with the **exact same `identifier` and `eventId`** cached in `idempotency_keys`—no second order, no second outbox row, no double charge.

Now reuse `order-001` with a modified quantity (`amount: 5`):

```bash
curl -i -X POST http://localhost:8080/shop \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: order-001" \
  -d '{
    "buyerIdentifier": "buyer-123",
    "items": [
      {
        "productIdentifier": "123456789",
        "amount": 5,
        "price": 49.90
      }
    ]
  }'
```

Because the canonical SHA-256 hash does not match the stored `request_hash`, `shop-api` rejects it with **`HTTP/1.1 422 Unprocessable Entity`**.

#### 3. Insufficient funds triggering the compensating Saga (`buyer-broke`)

Submit a `75.00` BRL order for `buyer-broke` (who only has `10.0000` BRL):

```bash
curl -i -X POST http://localhost:8080/shop \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: order-broke-001" \
  -d '{
    "buyerIdentifier": "buyer-broke",
    "items": [
      {
        "productIdentifier": "987654321",
        "amount": 3,
        "price": 25.00
      }
    ]
  }'
```

Wait a couple of seconds and check the order state:

```bash
curl -s http://localhost:8080/shop | jq
```

The order transitions `PENDING -> ERROR`. If you inspect the databases (via `psql` or Adminer at `http://localhost:8082`), product `987654321` is right back at `200`, `shop_validator.processed_events` contains a `COMPENSATE:<eventId>` row, `buyer-broke` still has `10.0000`, and zero ledger rows were written for the failed charge.

### Automated Integration Tests (`mvn test`)

Manual `curl` runs prove the happy path, not concurrency races. Running `mvn test` from the repository root spins up PostgreSQL 17 Testcontainers and Embedded Kafka across all three modules:

```bash
mvn test
```

Key scenarios verified automatically on every build:

- **`ShopApiIntegrationTest`** — launches 10 concurrent threads behind a `CountDownLatch` hammering `POST /shop` with the same `Idempotency-Key`, asserting all 10 receive `200 OK` with the exact same order `identifier`, exactly 1 row in `shop` and `outbox_events`, a modified payload returns `422`, and an `IN_PROGRESS` key returns `409 Conflict`. Also verifies `FOR UPDATE SKIP LOCKED` outbox polling across concurrent workers, terminal status monotonicity, and DLT quarantine.
- **`ShopValidatorIntegrationTest`** — proves duplicate `SHOP_TOPIC` deliveries reserve stock once, multi-item failures restore earlier reservations atomically, and `paymentFailedCompensatesInventoryAndPublishesErrorIdempotently` verifies that even if a `PAYMENT_FAILED` event carries the exact same `eventId` as the original reservation, `COMPENSATE:<eventId>` avoids key collision and duplicate compensation deliveries never double-restock.
- **`ShopPaymentIntegrationTest`** — verifies `SUM(CREDIT) - SUM(DEBIT) == 0` in `ledger_entries`, untouched balances and zero ledger rows on insufficient funds, duplicate `eventId` replay safety, and poison-pill quarantine.
- **`SagaEndToEndIntegrationTest`** — boots all three Spring Boot services (`shop-api`, `shop-validator`, and `shop-payment`) against a shared PostgreSQL 17 Testcontainer (three isolated databases) and Embedded Kafka, verifying both the full happy path (`PENDING -> SUCCESS`) and the full compensating Saga (`PENDING -> ERROR` with restored stock and recorded `COMPENSATE:%` entry).

---

## Trade-offs & What Still Needs Operational Care

Adding idempotency keys, a double-entry ledger, and compensating Sagas closes the biggest data-corruption holes, but this architecture still has sharp edges you need to manage in production:

1. **`idempotency_keys` TTL cleanup (`expires_at`).** We populate `expires_at` (defaulting to 24 hours via `shop.idempotency.ttl-hours`), but nothing currently deletes expired rows. Left unchecked, `idempotency_keys` will grow indefinitely and bloat the primary-key index. In production, either run a batched cleanup job (`DELETE` in bounded chunks to avoid long locks) or range-partition the table by `created_at` so you can `DROP` expired partitions cleanly. Also note that your TTL must be longer than your clients' maximum retry window—once a key is purged, a late retry becomes a new order.
2. **Synchronous `kafka.send(...).get()` inside `@Transactional` in downstream consumers.** `shop-api` uses a Transactional Outbox, while `shop-validator` and `shop-payment` currently await Kafka acknowledgment inside their DB transaction. That eliminates DB-commits-without-Kafka-publish, but leaves the inverse micro-window: if the JVM crashes *after* Kafka acknowledges the outbound message and *before* PostgreSQL commits, the transaction rolls back and retries later—producing a second outbound message with a newly minted `UUID.randomUUID()` `eventId`. For strict production financial pipelines, either put a Transactional Outbox in every service that emits events or derive deterministic outbound `eventId`s from the inbound `eventId` (e.g., UUIDv5) so retries emit the exact same downstream key.
3. **End-to-end decimal types.** `ShopItemDTO` still carries `Float price` from Part 1, which `LedgerPaymentService` converts to `BigDecimal` via `Float.toString(...)` before ledger math. In a real payments API, pass money as string-encoded `BigDecimal` (or integer minor units like cents) all the way from the HTTP contract to the database.
4. **Choreography vs. Orchestration as Sagas grow.** With three services and four topics (`SHOP_TOPIC`, `SHOP_STOCK_RESERVED_TOPIC`, `SHOP_PAYMENT_FAILED_TOPIC`, `SHOP_TOPIC_EVENT`), choreography is still easy to follow. Add fraud checks, shipping label generation, coupon redemption, and partial refunds, and the workflow fractures across a dozen listeners where nobody can tell why an order is stuck without stitching logs across services. Once a Saga exceeds 3–4 steps or requires timeouts (e.g., "cancel if payment does not settle in 5 minutes"), switch to an explicit Saga orchestrator or a durable workflow engine like Temporal.

### What's Next (Part 3)

Even with retries, idempotency, and compensations, messages *will* still end up in Dead-Letter Topics—because of bad deployments, schema drift, or downstream outages that outlast your retry backoff. And as write volume scales, polling `outbox_events` every second creates unnecessary database load.

In **Part 3**, we'll look at the operational half of resilient event systems: **inspecting and safely redriving DLT messages** without breaking ordering or duplicating side effects, and comparing **Debezium CDC** for log-based Outbox streaming against alternative broker architectures like **RabbitMQ**.
