# AI Usage Disclosure

## AI Tools Used
- **Claude Code** (claude-sonnet-4-6) by Anthropic — used throughout the development session

## Where AI Was Used

### System Design & Architecture
- Choosing microservice vs monolith approach
- Defining Kafka topic structure and DLQ strategy
- Designing the layered defence for concurrency (Redis lock + DB atomic update)
- Database schema design (entities, constraints, indexes)

### Code Generation
- Maven POM structure (parent + modules)
- Docker Compose configuration
- JPA entity definitions and repository query methods
- DTO classes (request/response)
- Kafka configuration and error handler setup
- Scheduler implementation
- Swagger/OpenAPI configuration

### Documentation
- README architecture diagram and quick-start guide
- API quick reference examples
- Design decisions and trade-offs table

## Manually Implemented / Reviewed Sections

- Business logic flow in `OrderService` — the Redis lock acquire/release pattern, layered validation order
- Idempotency strategy — the hash-based payload comparison approach
- `PaymentSimulatorService` — the random vs forced outcome logic and idempotency guard
- All unit test assertions were individually reviewed for correctness
- Concurrency test design (CountDownLatch + ExecutorService pattern)
- Error code taxonomy (`ErrorCode` enum) and HTTP status mapping

## Notes

All AI-generated code was reviewed, understood, and validated before inclusion. The overall architecture, technology choices, and correctness of business logic were human-directed throughout.



Can you Create a functionality of Cancel/Refund the order 
after it booked successfully

We have to refund the payment and restore the inventory also