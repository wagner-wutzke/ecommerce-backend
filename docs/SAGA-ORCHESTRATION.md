# Choreography SAGA Service Orchestration

## Overview

The order workflow is a Choreography SAGA: services react to domain events on Kafka and publish the
next event themselves. There is no central coordinator, saga state machine, or distributed
transaction. Each service owns its database work and signals success or failure through events.
Failure events can start compensating work in a previous participant.

```mermaid
sequenceDiagram
    participant O as Orders
    participant I as Inventory
    participant P as Payments
    participant F as Invoices
    participant S as Shipments
    O ->> I: OrderCreated
    I ->> P: InventoryCompleted
    P ->> F: PaymentCompleted
    F ->> S: InvoiceCompleted
    S ->> O: ShipmentCompleted
    I -->> O: InventoryFailed → cancel order
    F -->> P: InvoiceFailed → payment compensation
    S -->> F: ShipmentFailed → invoice compensation
```

The solid path is the normal flow; the dashed paths are failure/compensation reactions. Customer and
payment-method replication runs as a supporting workflow alongside order creation: Orders publishes
`CustomerReplicationRequested`; Customers publishes replication result events; Payments consumes
successful customer and payment-method replication events to maintain local copies.

## Order flow and compensation

1. **Orders** raises `CustomerReplicationRequested`, calculates and persists the order, and raises
   `OrderCreated`. Both producer methods are transactional event listeners configured to send after
   the Orders database transaction commits. They use the `orders-topic.v1` stream.
2. **Inventory** consumes `OrderCreated`, updates/reserves inventory, and publishes
   `InventoryCompleted` or `InventoryFailed`.
3. **Payments** consumes `InventoryCompleted`, processes payment, and publishes `PaymentCompleted`
   or `PaymentFailed`.
4. **Invoices** consumes `PaymentCompleted`, creates an invoice, and publishes `InvoiceCompleted` or
   `InvoiceFailed`.
5. **Shipments** consumes `InvoiceCompleted`, creates a shipment, and publishes `ShipmentCompleted`
   or `ShipmentFailed`.
6. **Orders** consumes `ShipmentCompleted` and calls its completion handler. In the current
   implementation that handler saves `OrderStatus.CREATED`; this is the actual persisted status,
   despite the log saying the process finished.

Compensation reactions implemented in consumers:

- `InventoryFailed` → Orders marks the order `CANCELLED`.
- `PaymentFailed` → Inventory calls `compensate`, restoring reserved inventory and publishing
  `InventoryFailed`.
- `InvoiceFailed` → Payments calls `compensate` and publishes `PaymentFailed`.
- `ShipmentFailed` → Invoices deletes the invoice for the order and publishes `InvoiceFailed`.

The repeated failure events in the compensation methods form a failure signal back through the
chain; they are not a distinct compensation command type. Not every failure event has an explicit
consumer (for example, `ShipmentFailed` is consumed by Invoices, and `InvoiceFailed` by Payments).
Business failure handling is separate from Kafka listener retry: service methods often catch
operational exceptions and publish a failure event, so those exceptions do not trigger Kafka
redelivery unless the handler rethrows.

## Kafka topics

All six names are configurable through environment variables and have the `.v1` defaults below.
Topics are shared event streams, not one topic per event class. Producers choose the destination
topic by service responsibility, and consumers subscribe to one or more streams and dispatch by the
deserialized event type.

| Topic (default)      | Producers                                                                 | Consumers / purpose                                                                                                                                 |
|----------------------|---------------------------------------------------------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------|
| `orders-topic.v1`    | Orders (`OrderCreated`, `CustomerReplicationRequested`)                   | Inventory starts order processing; Customers handles customer replication requests. Payments does not subscribe to this topic. |
| `customers-topic.v1` | Customers (customer replication results)                                  | Payments consumes `CustomerReplicationCompleted` and `PaymentMethodReplicationCompleted`.                                                           |
| `inventory-topic.v1` | Inventory (`InventoryCompleted`, `InventoryFailed`, plus product updates) | Payments consumes inventory completion; Orders consumes inventory failure. Inventory also has a product-update consumer on this stream.             |
| `payments-topic.v1`  | Payments (`PaymentCompleted`, `PaymentFailed`)                            | Invoices consumes payment completion; Inventory consumes payment failure for compensation.                                                          |
| `invoices-topic.v1`  | Invoices (`InvoiceCompleted`, `InvoiceFailed`)                            | Shipments consumes invoice completion; Payments consumes invoice failure for compensation.                                                          |
| `shipments-topic.v1` | Shipments (`ShipmentCompleted`, `ShipmentFailed`)                         | Orders consumes shipment completion; Invoices consumes shipment failure for compensation.                                                           |

Each consumer service has its own default group ID (`order-events-group.v1`,
`customer-events-group.v1`, `inventory-events-group.v1`, `payments-events-group.v1`,
`invoices-events-group.v1`, `shipments-events-group.v1`). Group IDs can be overridden with
`KAFKA_CONSUMER_GROUP`. Separate groups let each service independently read a shared topic. Payments
also has a configurable listener ID (`KAFKA_PAYMENT_LISTENER_ID`) used by its circuit-breaker
listener control.

Events in the shared domain model carry an `eventId`, `transactionId`, creation time, and origin;
order-related messages also carry the order DTO. Producers generally use the event ID as the record
key; payment events use the payment ID for completion and order ID for failure, while product
updates use product ID. The transaction ID is the order ID for the order saga, enabling correlation
across event hops. The exact record key varies by producer: Orders and the inventory, invoice, and
shipment outcome producers use event IDs; customer replication events use the transaction ID;
`PaymentCompleted` uses payment ID and `PaymentFailed` uses order ID. These keys provide
partitioning and ordering only within a topic partition; they do not impose a global order across
the saga's topics.

## Retry and dead-letter behavior

There are two different retry layers:

- **Producer send retry:** service producer configuration uses `acks=all`, `retries=3`, idempotence
  enabled, `max.in.flight.requests.per.connection=5`, and a 30-second delivery timeout. This covers
  transient broker send failures, not business processing retries.
- **Consumer processing retry:** listeners use record-level acknowledgement and a Spring Kafka
  `DefaultErrorHandler` with `DeadLetterPublishingRecoverer`. Orders, Inventory, Invoices,
  Shipments, and Customers use a fixed 2-second delay with three retries (in addition to the initial
  delivery). After exhaustion, the recoverer publishes the record to the conventional
  `<original-topic>.DLT` destination.

Payments uses configurable exponential backoff instead: `KAFKA_CONSUMER_MAX_RETRIES` defaults to 3,
multiplier defaults to `2.0`, ordinary retry initial delay comes from
`spring.kafka.consumer.properties.retry.backoff.ms` (3 seconds), and max interval defaults to 30
seconds. For `CircuitBreakerOpenException`, the separate schedule starts at 16 seconds and caps at
60 seconds. Retry state resets if the exception type changes, so the open-breaker schedule can
replace the ordinary schedule after the breaker opens. On exhaustion, the same dead-letter recoverer
convention applies. The standard listener error handler retries failures that escape the listener;
exceptions swallowed and converted to business failure events do not enter this retry policy.

The dead-letter destination is derived by Spring Kafka from the original topic with the `.DLT`
suffix; it is not explicitly declared or provisioned in this repository. Ensure these topics can be
created under the deployed broker's topic policy, and monitor them for records that need
investigation or replay. The Compose broker is a single-node local KRaft setup, so its replication
factor of one is for local development and does not provide production durability.

For local inspection, use Kafka UI at <http://localhost:8080>. The Compose Kafka broker is available
to host tools at `localhost:9092` and to containers at `kafka:29092`.

## Operational and consistency notes

- Kafka delivery and database writes are not one atomic transaction here. Orders explicitly has a
  TODO to persist its event before publishing (transactional outbox). A process crash between a
  database commit and send can leave state without its event; a crash around consumption can also
  lead to duplicate work.
- Idempotent producer configuration deduplicates producer retries within Kafka's producer protocol;
  it does not make database side effects exactly-once or deduplicate consumer redelivery. Handlers
  should be safe to repeat, ideally keyed by order ID/event ID and guarded by persisted state.
- Several service methods catch business exceptions and publish failure events. If publishing that
  failure event also fails, the transactional and send behavior should be checked carefully; the
  outbox pattern would close this reliability gap.
- Use `transactionId`/order ID, event ID, origin, topic, consumer group, retry attempt, and final
  outcome when tracing or inspecting the Kafka UI.

## Configuration references

Topic environment variables are `KAFKA_ORDERS_TOPIC`, `KAFKA_CUSTOMERS_TOPIC`,
`KAFKA_INVENTORY_TOPIC`, `KAFKA_PAYMENTS_TOPIC`, `KAFKA_INVOICES_TOPIC`, and
`KAFKA_SHIPMENTS_TOPIC`. The defaults are set in each service's `application.yml`. Listener backoff
and producer settings are in each service's `KafkaConfig` and `application.yml`; the payments retry
controls are under `app.kafka.retry`.
