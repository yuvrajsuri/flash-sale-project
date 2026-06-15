# Flash Sale & Payment Processing Platform

## Architecture

```
flash-sale-service (8080) ──── payment.requested ────▶ payment-processor-service (8081)
         ▲                                                        │
         └──────── payment.success / payment.failed ─────────────┘

Infrastructure: PostgreSQL · Redis · Apache Kafka
```

Two decoupled Spring Boot microservices:
- **flash-sale-service**: Product, Order, Payment REST APIs. Publishes payment events to Kafka. Consumes payment results.
- **payment-processor-service**: Simulates a payment gateway. Consumes `payment.requested`, publishes `payment.success` or `payment.failed`.

## Quick Start

### Prerequisites
- Docker & Docker Compose

```bash
# 1. Clone and enter project
cd flash-sale-platform

# 2. Copy env
cp .env.example .env

# 3. Start everything
docker-compose up -d

# 4. Check logs
docker-compose logs -f flash-sale-service
```

### Local Development (without Docker for services)

```bash
# Start only infrastructure
docker-compose up -d postgres redis zookeeper kafka

# Terminal 1 — flash-sale-service
cd flash-sale-service
export PATH=$HOME/.local/apache-maven-3.9.6/bin:$PATH
mvn spring-boot:run

# Terminal 2 — payment-processor-service
cd payment-processor-service
mvn spring-boot:run
```

## API Documentation

| Service | Swagger UI |
|---------|-----------|
| flash-sale-service | http://localhost:8080/swagger-ui.html |
| payment-processor-service | http://localhost:8081/swagger-ui.html |

## API Quick Reference

### Create Product
```bash
curl -X POST http://localhost:8080/api/products \
  -H "Content-Type: application/json" \
  -d '{
    "name": "iPhone 17",
    "price": 100000,
    "stock": 100,
    "saleStartTime": "2026-06-15T10:00:00",
    "saleEndTime": "2026-06-15T12:00:00"
  }'
```

### Create Order
```bash
curl -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: unique-key-001" \
  -d '{
    "userId": 101,
    "productId": 1,
    "quantity": 1
  }'
```

### Initiate Payment
```bash
curl -X POST http://localhost:8080/api/payments \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: pay-key-001" \
  -d '{
    "orderId": "ORD-1234567890",
    "amount": 100000,
    "paymentMethod": "UPI"
  }'
```

### Force Payment Outcome (testing)
```bash
curl -X POST http://localhost:8081/api/processor/force \
  -H "Content-Type: application/json" \
  -d '{
    "orderId": "ORD-1234567890",
    "amount": 100000,
    "paymentMethod": "UPI",
    "forceStatus": "SUCCESS"
  }'
```

## Running Tests

```bash
export PATH=$HOME/.local/apache-maven-3.9.6/bin:$PATH

# Unit tests (no infrastructure needed)
cd flash-sale-service && mvn test
cd payment-processor-service && mvn test
```

## Design Decisions

### Redis Distributed Lock
Redisson's `RLock` serializes stock reservation for the same product across all JVM instances. Wait timeout: 3s. Hold timeout: 5s (auto-released if process crashes).

### DB-Level Safety Net
`UPDATE products SET reserved_stock = reserved_stock + qty WHERE (stock - reserved_stock) >= qty` — even if two threads somehow get past the Redis lock, the DB update is atomic and will return 0 rows for the loser.

### Kafka At-Least-Once + Idempotency
Kafka may deliver the same message more than once (network retry, consumer restart). Every consumer checks for an existing record before processing. This makes all consumers idempotent.

### Order Expiry
A `@Scheduled` job runs every 30 seconds, finds `PAYMENT_PENDING` orders past their `expiresAt` (2 minutes from creation), marks them `EXPIRED`, and releases reserved stock.

### DLQ Strategy
3 retries with 1-second backoff. On exhaustion, messages route to `.DLQ` topic. A separate consumer logs these for ops investigation.

## Assumptions

- Price stored in smallest currency unit (e.g. paise for INR)
- One user can purchase a product exactly once per sale
- Payment must be completed within 2 minutes of order creation
- Kafka topic replication factor = 1 (single broker for demo; use 3+ in production)

## Trade-offs

| Decision | Pro | Con |
|----------|-----|-----|
| Monorepo | Single submission, one Docker Compose | Services must be kept independent manually |
| Redis lock + DB guard | Double safety on concurrency | Two network hops per order |
| At-least-once Kafka | High availability, no message loss | Requires idempotent consumers |
| Scheduler for expiry | Simple, no extra infra | ~30s window where stock is held beyond expiry |
