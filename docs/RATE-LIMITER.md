# Rate limiting

## Current behavior

The Orders service limits requests to `POST /api/v1/orders` with a Resilience4j `RateLimiter`. Other
Orders endpoints and the other five services are not covered. The limiter is a single bean shared
by requests handled in one Orders process; its quota is not keyed by caller or account.

Defaults allow 10 order-creation attempts per one-second refresh period and wait zero time for a
permit. A request that cannot acquire a permit returns `429 Too Many Requests` with an empty body.
The limiter runs before `OrderService.create`, so a rejected request does not create an order or
publish its associated events. Validation and request binding occur before the controller method,
so invalid requests that fail before method invocation do not consume a permit.

The policy is configured in
[`ecommerce-orders-service/src/main/resources/application.yml`](../ecommerce-orders-service/src/main/resources/application.yml):

| Environment variable | Default | Meaning |
|---|---:|---|
| `ORDER_RATE_LIMIT` | `10` | Permits per refresh period |
| `ORDER_RATE_REFRESH_PERIOD` | `1s` | Duration between permit refreshes |
| `ORDER_RATE_TIMEOUT` | `0s` | Maximum wait to acquire a permit |

`RateLimiterConfiguration` creates the named `orderCreation` limiter from these values. This is a
process-local fixed-period quota: restarting Orders resets its state, and running multiple Orders
replicas gives each replica an independent allowance. It is not a distributed or per-client limit.

## How it differs from the Payments circuit breaker

The Orders limiter controls how many order creation calls are admitted over time. The Payments
circuit breaker observes payment-processing failures and slow calls and can reject processing while
open. They protect different operations and use different policies. Kafka consumer retry/backoff
also remains separate: it delays failed record processing and does not cap event arrival volume. See
[Circuit breaker](CIRCUIT-BREAKER.md) and [SAGA orchestration](SAGA-ORCHESTRATION.md).

## Scope and operational considerations

- The limiter protects only `POST /api/v1/orders`; `GET`, `PUT`, and `DELETE` requests are not
  throttled by this bean.
- There is no authentication, trusted client key, or per-customer quota. All order creation calls
  compete for the same process-level permit pool.
- `429` responses do not currently include `Retry-After` or a structured error body.
- The quota is not shared across replicas. Use a distributed limiter backend if a cluster-wide
  limit is required, and define its outage behavior.
- This limiter does not regulate Kafka consumer throughput or message production from other
  services.

The default settings are suitable for demonstrating admission control locally. Choose limits and
state scope based on expected load and deployment topology before relying on them operationally.
