# Flash Sale & Payment Processing Platform — Design Spec
Date: 2026-06-15

---

## 1. Architecture Choice

**Option A — Two decoupled Spring Boot microservices in a Maven monorepo.**

- `flash-sale-service` (port 8080): Owns products, orders, payments API, publishes/consumes Kafka events
- `payment-processor-service` (port 8081): Consumes payment requests, simulates gateway, publishes results

**Why monorepo?** Single Git submission, shared Docker Compose, no cross-repo dependency management needed for an interview setting.

**Trade-offs:**
- ✅ Demonstrates real async microservice communication via Kafka
- ✅ Easier to run and demo with one `docker-compose up`
- ⚠️ Services share a repo but must NOT share code — no common module, they are independent deployments
- ⚠️ Adds operational complexity vs monolith (two JVMs, two ports)

---

## 2. Repository Structure

```
flash-sale-platform/
├── pom.xml                          ← parent POM (multi-module)
├── docker-compose.yml
├── .env.example
├── README.md
├── AI_USAGE.md
├── docs/
│   └── superpowers/specs/
│       └── 2026-06-15-flash-sale-platform-design.md
├── flash-sale-service/
│   ├── pom.xml
│   └── src/
│       ├── main/java/com/flashsale/
│       │   ├── config/          ← Redis, Kafka, Swagger config
│       │   ├── controller/      ← REST controllers
│       │   ├── service/         ← Business logic
│       │   ├── repository/      ← Spring Data JPA repos
│       │   ├── entity/          ← JPA entities
│       │   ├── dto/             ← Request/Response DTOs
│       │   ├── kafka/           ← Producers & Consumers
│       │   ├── scheduler/       ← Order expiry job
│       │   └── exception/       ← Global exception handler
│       └── resources/
│           └── application.yml
└── payment-processor-service/
    ├── pom.xml
    └── src/
        ├── main/java/com/paymentprocessor/
        │   ├── config/
        │   ├── controller/
        │   ├── service/
        │   ├── repository/
        │   ├── entity/
        │   ├── dto/
        │   ├── kafka/
        │   └── exception/
        └── resources/
            └── application.yml
```

---

## 3. Database Schema

### flash-sale-service (database: `flash_sale_db`)

```sql
CREATE TABLE products (
    id              BIGSERIAL PRIMARY KEY,
    name            VARCHAR(255) NOT NULL,
    price           BIGINT NOT NULL,              -- stored in paise/cents
    stock           INT NOT NULL,
    reserved_stock  INT NOT NULL DEFAULT 0,
    sale_start_time TIMESTAMP NOT NULL,
    sale_end_time   TIMESTAMP NOT NULL,
    created_at      TIMESTAMP DEFAULT NOW()
);

CREATE TABLE orders (
    id               BIGSERIAL PRIMARY KEY,
    order_number     VARCHAR(50) UNIQUE NOT NULL,  -- ORD-1001
    user_id          BIGINT NOT NULL,
    product_id       BIGINT NOT NULL REFERENCES products(id),
    quantity         INT NOT NULL,
    total_amount     BIGINT NOT NULL,
    status           VARCHAR(30) NOT NULL,
    idempotency_key  VARCHAR(255) UNIQUE NOT NULL,
    created_at       TIMESTAMP DEFAULT NOW(),
    expires_at       TIMESTAMP NOT NULL            -- created_at + 2 minutes
);

CREATE TABLE payments (
    id               BIGSERIAL PRIMARY KEY,
    payment_number   VARCHAR(50) UNIQUE NOT NULL,  -- PAY-001
    order_id         BIGINT NOT NULL REFERENCES orders(id),
    amount           BIGINT NOT NULL,
    payment_method   VARCHAR(50) NOT NULL,
    status           VARCHAR(30) NOT NULL,
    idempotency_key  VARCHAR(255) UNIQUE NOT NULL,
    created_at       TIMESTAMP DEFAULT NOW()
);
```

### payment-processor-service (database: `payment_processor_db`)

```sql
CREATE TABLE processor_payments (
    id               BIGSERIAL PRIMARY KEY,
    order_id         VARCHAR(50) NOT NULL UNIQUE,  -- idempotency guard
    payment_id       VARCHAR(50) NOT NULL,
    amount           BIGINT NOT NULL,
    payment_method   VARCHAR(50) NOT NULL,
    status           VARCHAR(30) NOT NULL,         -- PENDING/SUCCESS/FAILED
    force_status     VARCHAR(30),                  -- null = random mode
    processed_at     TIMESTAMP,
    created_at       TIMESTAMP DEFAULT NOW()
);
```

---

## 4. Order Lifecycle States

```
PENDING → PAYMENT_PENDING → PAYMENT_SUCCESS → CONFIRMED
                          → PAYMENT_FAILED
       → FAILED           (validation failure at creation)
       → EXPIRED          (2 min timeout, no payment)
CONFIRMED → REFUNDED      (bonus: refund workflow)
```

---

## 5. Redis Usage

| Key Pattern                        | Value                    | TTL     | Purpose                              |
|------------------------------------|--------------------------|---------|--------------------------------------|
| `idempotency:order:{key}`          | Serialized order response| 24h     | Prevent duplicate orders             |
| `idempotency:payment:{key}`        | Serialized payment resp  | 24h     | Prevent duplicate payments           |
| `lock:product:{productId}`         | "locked"                 | 5s      | Distributed lock for stock decrement |
| `sale:product:{productId}`         | Product sale info        | until sale end | Cache sale window check       |

**Distributed Lock Flow (Redisson):**
1. Try to acquire `RLock` on `lock:product:{id}` — wait max 3s, hold max 5s
2. Inside lock: read stock, validate, decrement `reserved_stock`
3. Release lock in `finally` block

**Why Redis for locks (not DB)?** DB row-level locks don't work across multiple JVM instances. Redis provides a single source of truth for all service instances.

---

## 6. Kafka Topics & Configuration

| Topic                    | Producer                    | Consumer                    | Purpose                        |
|--------------------------|-----------------------------|-----------------------------|--------------------------------|
| `payment.requested`      | flash-sale-service          | payment-processor-service   | Trigger payment processing     |
| `payment.success`        | payment-processor-service   | flash-sale-service          | Confirm successful payment     |
| `payment.failed`         | payment-processor-service   | flash-sale-service          | Handle failed payment          |
| `payment.requested.DLQ`  | Kafka retry mechanism       | Manual / ops team           | Dead letter for failed consume |
| `payment.result.DLQ`     | Kafka retry mechanism       | Manual / ops team           | Dead letter for result events  |

**DLQ Strategy:** Each consumer group gets 3 retry attempts (with backoff). After 3 failures the message is forwarded to the DLQ topic. A separate `@KafkaListener` on the DLQ logs and persists the failed message for investigation.

**Idempotency in Kafka consumers:** Before processing any event, check if `orderId` already exists in `processor_payments` table (payment-processor) or if order status has already moved past `PAYMENT_PENDING` (flash-sale). If so, acknowledge and skip.

---

## 7. Concurrency Handling

**Problem:** 50 users hit `POST /api/orders` simultaneously for a product with stock=10.

**Solution (layered defence):**

1. **Redis distributed lock** — only one thread at a time can read-and-decrement stock
2. **DB-level constraint** — UPDATE only succeeds when `(stock - reserved_stock) >= quantity`
3. **Unique constraint on `(user_id, product_id)`** — one purchase per user enforced at DB level
4. **Idempotency key** — same request replayed never creates a second order

**Expected result:** Exactly 10 orders succeed, remaining 40 get `409 OUT_OF_STOCK`.

---

## 8. Idempotency Rules

| Scenario                                      | Behaviour                                  |
|----------------------------------------------|--------------------------------------------|
| Same key, same payload → repeated            | Return cached response, no DB write        |
| Same key, different payload                  | Return `409 CONFLICT` with error message   |
| Different key, same payload                  | Process normally (new request)             |
| Duplicate Kafka event (same orderId)         | Skip processing, commit offset             |

Idempotency keys are stored in Redis with a 24h TTL. The full request payload hash is also stored to detect key+different-payload conflicts.

---

## 9. Failure Handling

| Scenario                                | Recovery                                                    |
|-----------------------------------------|-------------------------------------------------------------|
| Payment fails                           | payment.failed event → release stock, mark PAYMENT_FAILED   |
| Payment timeout (2 min)                 | Scheduler marks EXPIRED, releases stock                     |
| Kafka consumer crashes mid-processing   | Offset not committed, message re-delivered on restart        |
| Duplicate Kafka event                   | Idempotency check at consumer level, skip                   |
| payment-processor down                  | Message stays in Kafka, consumed when service recovers       |
| Same idempotency key, different payload | 409 CONFLICT returned immediately                           |

---

## 10. API Summary

### flash-sale-service (port 8080)
```
POST   /api/products              Create product
GET    /api/products/{id}         Get product

POST   /api/orders                Create order     [Header: Idempotency-Key]
GET    /api/orders/{id}           Get order

POST   /api/payments              Initiate payment [Header: Idempotency-Key]
GET    /api/payments/{id}         Get payment
```

### payment-processor-service (port 8081)
```
POST   /api/processor/force                       Force payment outcome
GET    /api/processor/payments/{orderId}          Get processor record
```

---

## 11. Technology Stack

| Layer        | Technology                          |
|--------------|-------------------------------------|
| Language     | Java 17                             |
| Framework    | Spring Boot 3.2                     |
| ORM          | Spring Data JPA + Hibernate         |
| Database     | PostgreSQL 15                       |
| Cache/Lock   | Redis 7 + Redisson                  |
| Messaging    | Apache Kafka 3.6                    |
| Build        | Maven 3.9 (multi-module)            |
| Docs         | SpringDoc OpenAPI (Swagger UI)      |
| Testing      | JUnit 5 + Mockito + Testcontainers  |
| Container    | Docker + Docker Compose             |

---

## 12. Testing Plan

| Test                        | Type        | Tool                        |
|-----------------------------|-------------|-----------------------------|
| Successful order flow       | Integration | Testcontainers (PG + Redis) |
| Payment failure flow        | Integration | Testcontainers + Kafka      |
| Duplicate order (idem key)  | Integration | MockMvc                     |
| Concurrent orders (50 users)| Integration | ExecutorService + MockMvc   |
| Idempotency key conflict    | Unit        | Mockito                     |
| Order expiry scheduler      | Unit        | Mockito                     |
| Payment processor simulate  | Unit        | Mockito                     |
| DLQ routing                 | Integration | Embedded Kafka              |
