# OpenTelemetry tracing design plan

The six services are Java 21 / Spring Boot applications. They use Spring MVC, Spring Kafka, Spring
Data JPA with H2, and Kafka for the order workflow. Their Kafka producers generally publish after
database commit. I don’t see interservice HTTP clients in the current projects, so the main order
path is event-driven; HTTP tracing is still useful for requests entering each service and for any
HTTP calls added later.

## 1. Target architecture

```text
HTTP client
    │ W3C traceparent / tracestate
    ▼
orders-service ── Kafka ──► inventory-service ── Kafka ──► payments-service
     │                                                       │
     └────────────── Kafka customer replication              ├──► invoices-service
                                                             │         │
                                                             └─────────┴──► shipments-service
                                                                          │
                                                                          └──► orders-service

Each service ── OTLP ──► OpenTelemetry Collector ── OTLP ──► Tempo ◄── Grafana
```

Run the Collector, Tempo, and Grafana alongside the existing stack in `ecommerce-compose.yml`. Send
traces from each service to the Collector over OTLP. Let the Collector batch and export spans to
Tempo; use Grafana’s Tempo data source to explore traces. Tempo’s current documentation describes
this OTLP Collector pipeline and the standard OTLP ports, `4317` for gRPC and `4318` for
HTTP. [Grafana Tempo Collector setup](https://grafana.com/docs/tempo/latest/set-up-for-tracing/instrument-send/set-up-collector/otel-collector/)

## 2. Instrumentation approach

Start with the OpenTelemetry Java agent attached to each service. This keeps the first stage mostly
configuration driven and can cover common Spring HTTP, Kafka, and JDBC operations. Add manual spans
for business operations that automatic instrumentation cannot name meaningfully, such as
`order.validate`, `inventory.reserve`, `payment.process`, `invoice.create`, and `shipment.schedule`.

For each service, set a stable resource identity:

- `service.name`: `orders-service`, `customers-service`, `inventory-service`, `payments-service`,
  `invoices-service`, or `shipments-service`
- `service.version`: the application version or image tag
- `deployment.environment.name`: for example `local`, `test`, or `production`

One configuration detail to resolve: the inventory app currently declares
`spring.application.name: products-service`, while its Compose service and project are named
inventory. Set its telemetry `service.name` to `inventory-service` so traces and Grafana searches
use a consistent name.

Use one shared agent version and one shared set of propagation and export defaults for all six
services. Keep service-specific endpoint, environment, and sampling settings configurable through
environment variables.

## 3. Trace propagation and workflow spans

Use W3C Trace Context (`traceparent`, and `tracestate` when present) as the standard propagation
format. For Kafka, inject that context into record headers when publishing, and extract it when
consuming. With agent instrumentation, verify that the Spring Kafka producer and listener paths
actually create spans and pass context through Kafka headers for the versions in use. Add manual
propagation only where the agent does not cover the path; avoid double-instrumenting the same send
or receive.

The expected order trace should show:

1. An HTTP server span for `POST /orders`.
2. Business spans for validating and saving the order.
3. A Kafka producer span for publishing `OrderCreated`.
4. A consumer/process span in inventory, with child spans for stock checks or reservation and
   database work.
5. A Kafka producer span for `InventoryCompleted`.
6. Payment processing and its resulting event.
7. Invoice processing and its resulting event.
8. Shipment processing and its resulting event.
9. The order service’s consumer span for completion or cancellation.

Customer replication events should also carry propagated context, so their spans can appear in the
originating order trace where the workflow remains short enough to keep together. Independent
administrative calls to the services should start their own traces.

## 4. Per-service instrumentation map

| Service               | Current role in the order flow                                                                                                                | Suggested spans and attributes                                                                                                                                       |
|-----------------------|-----------------------------------------------------------------------------------------------------------------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| **orders-service**    | HTTP order entry point; publishes `OrderCreated` and customer replication requests; consumes inventory failure and shipment completion events | HTTP server spans; `order.create`, `order.persist`, `order.complete`, `order.cancel`; Kafka send/process spans. Add safe `order.id`, event type, topic, and outcome. |
| **customers-service** | Consumes customer replication requests and emits replication results                                                                          | Kafka process spans around customer and payment-method replication; database spans; Kafka send spans for completion/failure events.                                  |
| **inventory-service** | Consumes `OrderCreated` and payment failure compensation; publishes inventory result events                                                   | Kafka process spans; `inventory.reserve` / `inventory.compensate`; database spans; producer spans for inventory completion/failure.                                  |
| **payments-service**  | Consumes inventory completion and replication results; has retry/backoff and circuit-breaker behavior; emits payment events                   | Kafka process spans; `payment.process` / `payment.compensate`; producer spans; explicit retry attempt spans and circuit-breaker state/outcome attributes.            |
| **invoices-service**  | Consumes payment completion or shipment failure; emits invoice events                                                                         | Kafka process spans; `invoice.create` / `invoice.compensate`; database spans; producer spans for invoice completion/failure.                                         |
| **shipments-service** | Consumes invoice completion and emits shipment result events                                                                                  | Kafka process spans; `shipment.create`; database spans; producer spans for shipment completion/failure.                                                              |

The existing producer and consumer classes provide natural places to verify these boundaries. Their
event handlers and event names are a good starting point for selecting useful manual business spans.

## 5. Retries, asynchronous work, and errors

For the configured payments consumer retry and circuit-breaker paths, capture each attempt’s
duration and result, plus a bounded retry attempt number and delay. Record exceptions on failed
spans and set error status where appropriate. Do not put exception text into custom attributes if it
could contain sensitive data.

Keep retries in the same trace when they happen promptly as part of processing the original event.
For delayed retries or dead-letter recovery that may occur much later, start a new trace and link it
to the original context. This avoids traces that remain open across long waits while preserving the
relationship. If a retry publishes another Kafka record, inject the active context or link context
again according to that policy.

## 6. Attributes and privacy

Use standard HTTP, messaging, database, and service resource attributes from the instrumentation
where available. Add a small set of safe business attributes:

- `order.id` as a correlation identifier, provided it is not sensitive
- Event type and Kafka topic
- Consumer group, partition, and offset where available
- Retry attempt, retry delay, and final outcome

Do not record payment details, customer personal data, credentials, or full message payloads. Avoid
using order IDs as metric labels; high-cardinality identifiers belong on traces only.

## 7. Sampling and rollout

For local development, use a high or full sampling rate so the complete workflow is easy to inspect.
For production, begin with a conservative parent-based sampling rate and tune it against traffic and
Tempo storage. If retaining failed or slow workflows is important, evaluate Collector tail sampling
after estimating the memory and operational cost.

Roll out in stages: first the orders entry point and Collector-to-Tempo path; then validate Kafka
propagation through inventory and payments; then enable the remaining services. Check both that
spans are visible and that a single order’s trace IDs match across HTTP and Kafka boundaries. Also
check that automatic and manual spans are not duplicated.

## 8. Deployment and verification checklist

- Add Collector, Tempo, and Grafana services and configuration to the local Compose stack.
- Give each service an OTLP endpoint pointing at the Collector and a consistent resource identity.
- Keep Collector export, sampling, and any production credentials in deployment configuration rather
  than source code.
- Confirm the HTTP root span, Kafka send/process spans, database spans, and manually named business
  spans appear in Tempo.
- Confirm propagation by tracing one order across all participating services and inspecting the
  Kafka record headers.
- Check retry attempt and failure spans in the payments workflow.
- Confirm no customer/payment payloads or other sensitive values appear in span attributes.


## Tracing Assessment

The **Java Agent is the best low-code starting point** for these services. They share the same basic
stack: Spring MVC, Spring Kafka, and JPA/JDBC. The Agent can automatically instrument common
framework operations, including Spring Kafka and JDBC, without adding an OpenTelemetry SDK
dependency or writing propagation code in each producer and
consumer. [Supported Java Agent libraries](https://opentelemetry.io/docs/zero-code/java/agent/supported-libraries/)

The earlier proposal was more code-heavy than necessary in one respect: I would **not start by
adding manual spans around every database operation, Kafka send, and consumer**. Let the Agent
handle those boundaries first. Add only the business details the Agent cannot infer, chiefly
meaningful order processing steps and the requested `id` and `orderNumber` attributes.

There are two important constraints:

- **Business attributes need a deliberate solution.** The Agent won’t know that a field in
  `OrderDTO` should become `order.id` or `order.number`. A small amount of application
  instrumentation will likely be needed if you want those attributes on spans. Alternatively, you
  can rely on standard automatic spans and search by trace ID, without putting those business
  attributes on every span.
- **Verify Kafka behavior with the project’s exact versions.** The services use Spring Boot 4.1.0,
  with some variation in Spring Kafka dependencies. Agent support exists for Spring Kafka, but the
  automated test walkthrough should confirm that context reaches the producer, consumer, and retry
  paths in this specific setup.

## Simpler, more configurable approach

Use an **Agent-first setup with shared deployment configuration**:

1. **Docker:** Make the Java Agent JAR available to each service container, then attach it with
   `JAVA_TOOL_OPTIONS`. Define common `OTEL_*` environment settings once with a Compose YAML anchor
   and set each service’s `OTEL_SERVICE_NAME` individually. Baking a pinned Agent JAR into a shared
   runtime image is more predictable than downloading it when a container starts.
2. **Kubernetes:** Use the OpenTelemetry Operator to inject/configure the Java Agent through a
   shared `Instrumentation` resource, then set the service name in each workload. This keeps most
   tracing settings in deployment manifests instead of application code.
3. **Export:** Send OTLP from each Agent to `grafana/otel-lgtm`. The image includes an OpenTelemetry
   Collector and Tempo; its documented OTLP ports are 4317 and
    4318. [Grafana Docker LGTM documentation](https://grafana.com/docs/opentelemetry/docker-lgtm/)
4. **Defaults:** Set full sampling explicitly, configure the seven-day retention in Tempo, and use
   consistent resource attributes. Suppress or sanitize database statement attributes if they could
   expose sensitive values.
5. **Application changes:** Begin with no business spans. After the first trace walkthrough, add a
   small number of manual spans around order creation, inventory processing, payment, invoice, and
   shipment only where the automatic trace lacks useful business meaning. Add `id` and `orderNumber`
   at the order span or relevant business spans if those fields are required in Tempo searches.

This avoids maintaining custom HTTP header and Kafka header propagation code across six services.
The Java Agent should propagate context at the instrumented boundaries; verification is still
essential, especially for events published from `@TransactionalEventListener` and for consumer
retry/dead-letter handling.

## Fit with your deployment requirements

The 1,000 requests/minute target is modest in request rate, but the trace volume will be higher
because each order creates spans across multiple services and databases. With 100% sampling,
estimate capacity using total spans per completed order, not just incoming HTTP requests.

The `otel-lgtm` image is documented for **development, demos, and testing**, rather than as a
production tracing
platform. [Grafana Docker LGTM documentation](https://grafana.com/docs/opentelemetry/docker-lgtm/)
It is suitable for local Docker and verification. For Kubernetes, sending data to that Docker-hosted
instance is possible only if the cluster can reach its OTLP endpoint; protect that route and plan
for storage and availability. If Kubernetes is a production target, consider keeping LGTM for local
development and choosing a production-supported Tempo deployment or Grafana Cloud for the cluster.

One requirement interaction needs a clear limit: **same trace across delayed Kafka work plus
seven-day retention** works while the workflow finishes within that retention window. If a message
is processed after the trace data has expired, Tempo can’t show the full original trace even if the
propagated context keeps the same trace ID.