# E-commerce Event-Driven Backend

A local learning project that implements an e-commerce order workflow with six Spring Boot services,
Kafka, separate H2 databases, and a choreography-based saga. The Orders service is the primary REST
entry point. The stack also demonstrates Kafka retries and dead-letter topics, a Payments circuit
breaker, and distributed tracing with the OpenTelemetry Java agent and Grafana LGTM.

This repository is intended for local development and portfolio use. It has no authentication or
authorization and is not configured for production deployment.

## Architecture

```mermaid
flowchart LR
    Client --> Orders
    Orders -- OrderCreated --> Inventory
    Inventory -- InventoryCompleted --> Payments
    Payments -- PaymentCompleted --> Invoices
    Invoices -- InvoiceCompleted --> Shipments
    Shipments -- ShipmentCompleted --> Orders
    Inventory -. InventoryFailed .-> Orders
    Payments -. PaymentFailed .-> Inventory
    Invoices -. InvoiceFailed .-> Payments
    Shipments -. ShipmentFailed .-> Invoices
    Orders -. CustomerReplicationRequested .-> Customers
    Customers -. replication results .-> Payments
    Orders <--> Kafka
    Inventory <--> Kafka
    Payments <--> Kafka
    Invoices <--> Kafka
    Shipments <--> Kafka
    Customers <--> Kafka
```

Each service owns its database and performs local transactions. Kafka events move the workflow
between services, so order state is eventually consistent. There is no distributed transaction or
central saga coordinator. The detailed event flow, topic mapping, retry policies, and compensation
behavior are in [SAGA orchestration](docs/SAGA-ORCHESTRATION.md).

| Service | Host port | Primary responsibility | REST base path |
|---|---:|---|---|
| Orders | 9000 | Order API, order persistence, saga outcome handling | `/api/v1/orders` |
| Customers | 9010 | Customer API and customer replication responses | `/api/v1/customers` |
| Inventory | 9020 | Product and stock APIs, order inventory processing | `/api/v1/products`, `/api/v1/inventory` |
| Payments | 9030 | Payment API and payment workflow processing | `/api/v1/payments` |
| Invoices | 9040 | Invoice API and invoice workflow processing | `/api/v1/invoices` |
| Shipments | 9050 | Shipment API and shipment workflow processing | `/api/v1/shipments` |

The REST controllers expose CRUD-style operations where implemented; see each service README for
service-level details. Business workflow operations are mostly event-driven. Kafka UI is at
<http://localhost:8080>, and Grafana is at <http://localhost:3000>.

## Technology and modules

- Java 21, Spring Boot, Spring MVC, Bean Validation, Spring Data JPA and Hibernate
- Apache Kafka and Spring Kafka
- H2 file databases, one per business service
- Maven and Docker Compose
- Spring Cloud Circuit Breaker with Resilience4j in Payments
- OpenTelemetry Java agent, OTLP, and Grafana LGTM for traces
- `ecommerce-commons-domain`: shared domain entities, DTOs, and event types
- `ecommerce-commons-data-replication`: repositories and services used for local replicated data

Sharing domain Java types does not mean services share a database. Replicated data is updated
asynchronously; the service that owns the source data remains authoritative.

## Build and run

Prerequisites: Docker with the Compose plugin, Maven, and a Java 21 installation for local builds.
The Docker images use Java 21 runtime images. Ensure `${HOME}` is set: Compose bind-mounts persistent
data under `${HOME}/ecommerce-backend/data/`.

From the repository root, build and install the shared Maven modules, package the six services, and
build their local Docker images:

```bash
./build-images.sh
```

Start the stack:

```bash
docker compose -f ecommerce-compose.yml up -d
docker compose -f ecommerce-compose.yml ps
```

Follow a service's logs or stop the stack:

```bash
docker compose -f ecommerce-compose.yml logs -f orders-service
docker compose -f ecommerce-compose.yml down
```

The Compose stack includes a single-node Kafka broker, Kafbat Kafka UI, Grafana LGTM, and all six
services. Host applications connect to Kafka at `localhost:9092`; containers use `kafka:29092`.
Service database, Kafka, and LGTM data persist in the bind-mounted directories under the home
directory. To reset local data, stop the stack and remove the relevant directories beneath
`~/ecommerce-backend/data/`.

The Compose file sets `SERVICE_INVOICES_FAILING=true` to make invoice processing fail and exercise
the compensation path. To try the successful workflow, change that value to `false` under
`invoices-service` in `ecommerce-compose.yml`, then recreate the service:

```bash
docker compose -f ecommerce-compose.yml up -d --force-recreate invoices-service
```

`SERVICE_SHIPMENTS_FAILING` defaults to `false`. Other failure switches are defined in the service
configuration and can be set in Compose to exercise additional paths.

## Submit an order

With the stack running, create an order through Orders. The sample product and customer identifiers
are seeded by the service SQL data:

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

Orders returns `201 Created` with an order representation when the request is accepted. Processing
continues asynchronously; use the returned ID with
`GET http://localhost:9000/api/v1/orders/{id}` to inspect the saved order. A response does not
confirm that every downstream service completed. With invoice failure disabled, the intended happy
path ends at `ShipmentCompleted`; inspect the current persisted order status before treating the
workflow as complete because the current completion handler saves `CREATED` (see the known gaps
below).

## Tracing

The Customers, Inventory, Payments, Invoices, and Shipments images include OpenTelemetry Java agent
`2.34.0`. Compose sends OTLP traces to `otel-lgtm:4317` with W3C trace context propagation and full
sampling. The Orders image currently does not attach the agent, so its create request does not emit
the root span or `order.id`/`order.number` attributes. Open Grafana at <http://localhost:3000>,
choose **Explore** and the Tempo data source, then search recent traces from the instrumented
services.

JDBC instrumentation, metrics export, and log export are disabled in the current Compose
configuration. The LGTM service is for local development; it uses one container and seven-day Tempo
retention. See [Distributed tracing](docs/TRACING.md) for the exact settings and limitations.

## Resilience patterns

- **Circuit breaker:** Payments wraps processing triggered by `InventoryCompleted` with a Resilience4j
  circuit breaker. The listener pauses while the breaker is open and resumes in half-open or closed
  state. Since one listener container serves several event types, pausing also delays unrelated
  events consumed by that container. See [Circuit breaker](docs/CIRCUIT-BREAKER.md).
- **Retries and dead letters:** consumers retry records that escape the listener and route exhausted
  failures to `<topic>.DLT`. Retry delays differ by service. Business failures that are converted
  into failure events do not necessarily trigger Kafka retries. See
  [SAGA orchestration](docs/SAGA-ORCHESTRATION.md).
- **Rate limiting:** Orders limits `POST /api/v1/orders` to 10 requests per one-second period by
  default and returns `429` when no permit is available. The limiter is local to one process, is
  not keyed by client, and does not cover other endpoints or Kafka. See
  [Rate limiting](docs/RATE-LIMITER.md).

## Known limitations

- There is no authentication or authorization. Do not expose the services as-is.
- Orders has no transactional outbox. Its database commit and event publication are not atomic; a
  process failure between them can leave an order without its event.
- Consumer business idempotency is incomplete. Kafka producer idempotence helps with producer retry
  behavior, but it does not prevent duplicate consumer-side database effects.
- The order completion handler currently saves `OrderStatus.CREATED` after `ShipmentCompleted`,
  despite logging that processing finished. Completion state should be reviewed before relying on
  the returned order status.
- Retry and failure behavior varies by service. Dead-letter records require monitoring and manual
  investigation or replay; they do not repair business state automatically.
- Compose runs a single Kafka broker and H2 databases. It does not provide broker replication,
  production database operations, secrets management, alerting, or production telemetry retention.
- H2 consoles are enabled by default in service configuration. Review or disable them before any
  deployment beyond a trusted local environment.

## Documentation

- [SAGA orchestration and Kafka behavior](docs/SAGA-ORCHESTRATION.md)
- [Circuit breaker in Payments](docs/CIRCUIT-BREAKER.md)
- [Rate limiter implementation status](docs/RATE-LIMITER.md)
- [Distributed tracing](docs/TRACING.md)

Each service and shared module also has a local README with its implementation details.
