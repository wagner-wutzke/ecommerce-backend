# Distributed tracing

The local Docker Compose stack includes Grafana LGTM and shared OpenTelemetry environment settings.
Five service images currently bundle and start the OpenTelemetry Java agent. The Orders image does
not: its Dockerfile no longer attaches the agent, and its controller no longer adds order
attributes. As a result, the current checkout does not provide the documented end-to-end trace root
for order creation, even though the other services have agent-based instrumentation.

![tracing-grafana.png](resouces/tracing-grafana.png)

## Components and configuration

Customers, Inventory, Payments, Invoices, and Shipments Dockerfiles download OpenTelemetry Java
agent `2.34.0` during image builds and start with `-javaagent`. The Orders Dockerfile does not
currently do this. Compose still provides shared exporter settings and a service-specific
`OTEL_SERVICE_NAME` for all six services:

| Setting | Local value |
|---|---|
| Export endpoint | `http://otel-lgtm:4317` (gRPC) |
| Protocol | `grpc` |
| Propagators | W3C `tracecontext,baggage` |
| Trace sampler | `always_on` |
| Metrics and logs exporters | disabled |
| Compose service names | `orders-service`, `customers-service`, `inventory-service`, `payments-service`, `invoices-service`, `shipments-service` |
| Resource attributes | namespace `ecommerce`, version `${SERVICE_VERSION:-1.0.0-SNAPSHOT}`, environment `${OTEL_ENVIRONMENT:-local}` |

The `grafana/otel-lgtm` service exposes Grafana on <http://localhost:3000> and OTLP ports 4317 and
4318. Compose retains LGTM data below `${HOME}/ecommerce-backend/data/otel-lgtm`. The configured
Tempo block retention is seven days. The image tag is `latest`, so exact LGTM component versions can
change when images are rebuilt.

## Seeing an order trace

1. Start the full stack using the commands in the [root README](../README.md#build-and-run).
2. Submit an order to `POST http://localhost:9000/api/v1/orders`.
3. Open Grafana at <http://localhost:3000>, select **Explore**, and query the Tempo data source for
   recent traces or the `orders-service` service.
4. Search the traces emitted by the five instrumented services and follow available Kafka producer
   and consumer spans. Orders currently does not emit an agent-based root span or custom
   `order.id`/`order.number` attributes.

Use the order ID or creation time to narrow the search. A request returning `201 Created` means the
order was accepted by Orders; the later participants run asynchronously. The default Compose setup
sets `SERVICE_INVOICES_FAILING=true`, so the trace is useful for following the failure and
compensation path. Set it to `false` on `invoices-service` to exercise the normal completion path.

## What the agent instruments

The Java agent provides automatic instrumentation for supported Spring MVC, Spring Kafka, and JDBC
operations, along with W3C context propagation on instrumented boundaries in services that attach
the agent. The repository does not add custom spans for every business step. Kafka propagation and
retry/dead-letter traces should be verified against the agent and framework versions used by the
built images when changing dependencies.

JDBC agent instrumentation is explicitly disabled with `OTEL_INSTRUMENTATION_JDBC_ENABLED=false` in
Compose. Therefore, do not expect JDBC spans from the current local stack. Metrics and log export are
also disabled; this setup is for trace exploration.

## Configuration overrides

The shared Compose anchor `x-otel-environment` defines the common settings. Service names are
configured separately on each business service. The `SERVICE_VERSION` and `OTEL_ENVIRONMENT`
variables override the resource attributes. To change sampling or enable another signal, update the
anchor and ensure the LGTM endpoint and receiver support the chosen protocol.

The agent version is pinned independently in the five instrumented service Dockerfiles via
`OTEL_JAVA_AGENT_VERSION` (default `2.34.0`). The Orders Dockerfile currently has no agent version
setting. Rebuild service images after changing the agent. A locally run application without the
Docker image does not automatically receive the agent; attach an agent yourself and set an OTLP
endpoint reachable from the host, such as `http://localhost:4317`.

## Scope and limitations

- This is a local development and demonstration setup, not a production telemetry deployment.
- Orders currently has no Java agent attached, so its HTTP create request is not the root span for
  the trace and its `order.id`/`order.number` span attributes are absent. The Compose telemetry
  environment variables alone do not instrument an application.
- Sampling is 100%, which is useful locally but can create substantial trace volume at scale.
- LGTM is one local container with bind-mounted storage. Availability, access control, alerting,
  backup, and production retention management are not configured here.
- Retention is seven days. A trace may no longer be queryable after its blocks expire, even if later
  Kafka work retains the same trace context.
- Trace context can correlate work across Kafka only when the producer and consumer paths are
  instrumented and the message carries the propagated headers. Validate this when upgrading the
  agent, Spring Boot, or Spring Kafka.
- Avoid adding customer details, payment data, credentials, or full message payloads as span
  attributes. Order IDs are useful trace attributes but should not be metric labels.
