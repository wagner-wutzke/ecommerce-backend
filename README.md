# E-commerce Event-Driven Backend

## Introduction

This repository contains a local educational e-commerce system made up of six Spring Boot
microservices. The Orders service exposes the main order REST API. The services exchange business
events asynchronously through Kafka and maintain their own H2 file databases.

The project demonstrates service boundaries, event-driven workflows, a choreography-based SAGA,
database-per-service with replicated read data, circuit breaking, and distributed tracing. It is
intended for local learning and portfolio use. It has no authentication or authorization and is not
configured as a production deployment.

## Project goals

1. Demonstrate event-driven communication between microservices.
2. Demonstrate the Single-Database-per-Service pattern with data replication.
3. Demonstrate a choreography-based SAGA across multiple microservices.
4. ~~Demonstrate idempotent consumer business processing for event-driven operations. **Status: not yet
   implemented.**~~
5. ~~Demonstrate retries and dead-letter handling for failed event processing. **Status: implemented
   in all six services. Policies differ.**~~
6. Demonstrate the Circuit Breaker pattern in the Payments service.
7. Demonstrate the Rate Limiter pattern in the Payments service.
8. Demonstrate packaging and running the complete application stack with Docker Compose.
9. Demonstrate Traceability of Order Processing through all services, using Grafana.

## Architecture and event-driven design

The system consists of independently deployable services. Orders accepts REST requests and stores
orders. Services publish events to Kafka after local business operations; interested services
consume those events and update their own state. The order workflow spans separate local database
transactions rather than a distributed transaction.

This event-driven approach avoids making the customer request wait on a synchronous chain of service
calls. Kafka buffers work while consumers catch up, and each consumer can be scaled independently.
Services also have fewer direct runtime dependencies on one another.

The tradeoffs are eventual consistency, duplicate delivery, more involved error handling, and a
workflow that is harder to follow than a single request/response call. A successful Kafka publish
means the broker accepted the record; it does not confirm that downstream business processing
completed.

## Further Documentation

- [SAGA-ORCHESTRATION](docs/SAGA-ORCHESTRATION.md)
- [RATE-LIMITER](docs/RATE-LIMITER.md)
- [CIRCUIT-BREAKER](docs/CIRCUIT-BREAKER.md)
- [TRACING](docs/TRACING.md)

## Microservice stack

The full Compose stack contains these business services:

| Service   | Port | Responsibility                                                             |
|-----------|-----:|----------------------------------------------------------------------------|
| Orders    | 9000 | Public order REST API, order persistence, and saga outcome handling        |
| Customers | 9010 | Customer data and customer/payment-method replication responses            |
| Inventory | 9020 | Product and stock processing, including compensation after payment failure |
| Payments  | 9030 | Payment processing and payment outcome events                              |
| Invoices  | 9040 | Invoice processing and invoice outcome events                              |
| Shipments | 9050 | Shipment processing and shipment outcome events                            |

The shared infrastructure includes Kafka, Kafbat UI, and `grafana/otel-lgtm` for local tracing.
Kafka UI is available at <http://localhost:8080>; Grafana is available at <http://localhost:3000>.
The services use the host ports shown above. Inside the Compose network, they connect to Kafka at
`kafka:29092`.

## Technologies

- Java 21 and Spring Boot 4.1.0
- Spring MVC, Jakarta Bean Validation, Spring Data JPA and Hibernate
- Apache Kafka and Spring Kafka
- H2 file databases
- Maven, Docker and Docker Compose
- Spring Cloud Circuit Breaker with Resilience4j in Payments
- OpenTelemetry Java agent, OTLP and Grafana LGTM for local tracing
- Shared Maven modules: `ecommerce-commons-domain` for domain types and
  `ecommerce-commons-data-replication` for replication repositories and services

## Single-Database-per-Service

Each business service has its own H2 database file and repository layer. The configured database
names include `orders-db`, `customers-db`, `inventory-db`, `payments-db`, `invoices-db`, and
`shipments-db`. Services do not read or write another service’s database directly. Each service owns
its schema and updates its tables on startup with Hibernate’s `ddl-auto: update` setting.

When a service needs a local copy of data owned elsewhere, the project requests and replicates that
data through Kafka events. The shared `data-replication` module provides persistence helpers for
orders/order lines, customers, and payment methods. These copies are eventually consistent and
support local service workflows; the source service remains authoritative. Sharing Java types
through the `domain` module does not mean the services share a database.

## Choreography-based SAGA

An order is processed through events and local transactions. Each participant reacts to events and
publishes its own result; no central orchestrator directs every step. The diagram shows the happy
path. Failure paths publish failure events and can trigger compensating work; for example, Inventory
handles `PaymentFailed` by compensating its earlier inventory operation. Orders marks the order
cancelled when it handles `InventoryFailed`, and marks the order complete after `ShipmentCompleted`.

<p align="center">
  <img src="docs/resouces/saga-happy-path.png" width="800" alt="Happy path of the order choreography saga">
</p>

A saga is eventually consistent: an order can remain in an intermediate state while messages are
being handled. Retries and dead-letter records preserve failed work for later investigation, but do
not automatically repair business state.

## Circuit Breaker

The Payments service applies a Resilience4j circuit breaker to payment processing triggered by
`InventoryCompleted`. It tracks failures and slow calls, rejects work while open, and permits
recovery probes while half-open. Its current settings use a ten-call count window, a 50% failure
threshold, a 75% slow-call threshold, a two-second slow-call duration, a 15-second open interval,
and three half-open calls.

On payment failure or an open-breaker rejection, the consumer throws so the Kafka error handler can
retry and eventually route the record to a dead-letter topic. The Payments listener pauses while the
breaker is open and resumes in half-open or closed states. Because one listener container handles
multiple event types, this also pauses unrelated messages handled by that container.
See [the detailed circuit breaker documentation](ecommerce-payments-service/circuit-breaker.md).

## Rate Limiter

Rate limiting remains a project goal, but the current `main` checkout does not contain a rate
limiter. The Payments service's circuit breaker and Kafka retry/backoff address failures and
processing recovery; they do not cap admitted request or event volume. 
See [the rate limiter status and design considerations](docs/RATE-LIMITER.md).

## Traceability

Each service Dockerfile attaches the OpenTelemetry Java agent. The Compose configuration assigns a
service name, sends OTLP traces to `otel-lgtm:4317`, propagates W3C trace context and baggage, and
enables full sampling for local inspection. The Orders controller adds `order.id` and, when
available, `order.number` to the active span. The agent supplies automatic framework instrumentation
and context propagation for supported HTTP, Kafka, and JDBC operations.

Use Grafana at <http://localhost:3000> to explore traces. This setup is for local development; it
does not define a production sampling, alerting, or retention strategy. See [tracing.md](docs/TRACING.md)
for additional tracing guidance.

## Build and run the complete stack

From the repository root, build the shared Maven modules and all six service images:

```bash
./build-images.sh
```

The Compose file sets `SERVICE_INVOICES_FAILING=true` to exercise a failure path. To see the
successful happy path, change that value to `false` under `invoices-service` in
`ecommerce-compose.yml` before starting the stack.

Then start the full local stack:

```bash
docker compose -f ecommerce-compose.yml up -d
```

Check container state and logs with:

```bash
docker compose -f ecommerce-compose.yml ps
docker compose -f ecommerce-compose.yml logs -f orders-service
```

Stop the stack with:

```bash
docker compose -f ecommerce-compose.yml down
```

The Kafka broker is also available from the host at `localhost:9092`. The dedicated Kafka-only
Compose file is [others/kafka-compose.yml](others/kafka-compose.yml); it starts Kafka and its UI
without the business services.

## Test the order workflow

With the full stack running, submit an order to the Orders service. For example:

```bash
curl -i -X POST http://localhost:9000/api/v1/orders \
  -H 'Content-Type: application/json' \
  -d '{
    "orderLines": [
      {"productId":"00000000-0000-4000-8000-000000000007","quantity":2,"price":415.75},
      {"productId":"00000000-0000-4000-8000-000000000008","quantity":3,"price":226.25},
      {"productId":"00000000-0000-4000-8000-000000000009","quantity":1,"price":355.15}
    ],
    "customerId":"50000010-5010-5010-5010-500000000010",
    "paymentMethodId":"60000010-6010-6010-6010-600000000010"
  }'
```

A successful request returns `201 Created` and an order representation. Processing continues
asynchronously. Use the returned order `id` to inspect the order with
`GET http://localhost:9000/api/v1/orders/{id}` and follow the trace in Grafana to see downstream
work. With the default Compose failure setting, invoices deliberately fail, so this run exercises a
non-happy path. With invoice failure disabled, the workflow can continue through shipment
completion. A cancellation is recorded when the saga produces an `InventoryFailed` event and Orders
handles it.

## Known gaps

- **Authentication and authorization are absent.** The application is intended for local use and
  should not be exposed as-is.
- **There is no transactional outbox.** Orders publishes events after committing its database
  transaction. A crash between commit and publish can leave a saved order whose event was never
  sent.
- **Business idempotency is incomplete.** Kafka producer idempotence is enabled, but it does not
  prevent a consumer from applying a duplicate event’s business side effect.
- **Retry policies differ.** All six services configure retries and dead-letter publishing, but
  Orders, Customers, Inventory, Invoices, and Shipments use fixed backoff while Payments uses
  exponential backoff with a breaker-specific delay. Dead-letter records still need operational
  inspection and recovery.
- **Local infrastructure is minimal.** The stack uses H2 and a single Kafka broker, without broker
  replication or production-grade database operations and secrets management.
- **Persistent data is stored under the host home directory.** The Compose stack bind-mounts each
  service database, Kafka broker data, and LGTM data under `~/ecommerce-backend/data/`. Docker
  Compose uses `${HOME}` to resolve the host home directory; ensure that variable is set when you
  start the stack.
- **Operational coverage is incomplete.** Tracing is available locally, but alerting and a
  production retention/sampling policy are not configured.
