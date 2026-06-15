# Flash Sale Platform Implementation Plan

**Goal:** Two-microservice flash sale platform with inventory reservation, async payment via Kafka, Redis idempotency/locking, and order expiry.

**Architecture:** flash-sale-service (8080) owns all business APIs. payment-processor-service (8081) simulates gateway via Kafka. Both share PostgreSQL, Redis, Kafka via Docker Compose.

**Tech Stack:** Java 17, Spring Boot 3.2, Spring Data JPA, PostgreSQL, Redis + Redisson, Apache Kafka, SpringDoc OpenAPI, JUnit 5 + Mockito

---

Tasks:
1. Parent POM + project skeleton
2. Docker Compose + application configs
3. Entities + enums (flash-sale-service)
4. Repositories (flash-sale-service)
5. DTOs + exception handling (flash-sale-service)
6. Redis config + IdempotencyService
7. Kafka config + events + producer (flash-sale-service)
8. ProductService + ProductController
9. OrderService + OrderController (core Redis lock logic)
10. PaymentService + PaymentController
11. Kafka consumer + OrderExpiryScheduler
12. Full payment-processor-service
13. Unit tests
14. Concurrency integration test
15. Swagger + README + AI_USAGE.md
16. Build verification
