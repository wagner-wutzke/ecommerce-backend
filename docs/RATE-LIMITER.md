# Rate limiter

## Current implementation status

The current `main` checkout does **not** implement a rate limiter. There is no rate-limiter
dependency, configuration, filter/interceptor, or request admission logic in the Payments service
or the other services. The root README lists rate limiting as a project goal and previously
pointed to a Payments `rate-limiter` branch, but that branch is not present in this checkout or
among the branches advertised by its configured Git remote. This document therefore describes the
actual state; it does not claim that requests are currently throttled.

The Payments service exposes REST endpoints under `/api/v1/payments` and consumes Kafka events for
payment workflow processing. Neither path has rate limiting today. In particular, the Kafka
consumer's retry/backoff settings control redelivery after processing errors; they do not cap the
number of new events accepted over a time window.

## Existing controls that are related but different

Payments uses a Resilience4j circuit breaker around payment processing triggered by
`InventoryCompleted`. The breaker observes failures and slow calls, opens when its configured
thresholds are reached, and allows limited probes in half-open state. It protects processing while
a downstream operation is unhealthy; it does not enforce a requests-per-second or requests-per-user
quota. See [the circuit breaker documentation](CIRCUIT-BREAKER.md).

The Kafka consumer error handler retries records that fail processing and routes exhausted failures
to a dead-letter topic. Those retries are delayed, but they are not admission control. Producer
retries likewise address transient broker send failures, not caller or event volume.

## What a rate limiter would need to define

If rate limiting is added, its scope and policy should be explicit:

- **Traffic boundary:** HTTP requests to Payments, Kafka listener processing, or both. Limiting one
  does not automatically limit the other.
- **Quota key:** for HTTP, an authenticated user/client or a trusted network identity; for Kafka,
  typically a consumer/service or business key. The application currently has no authentication, so
  a client identity policy cannot safely assume a user ID is trustworthy.
- **Algorithm and behavior:** token bucket or another defined algorithm, limit, refill/window, burst
  allowance, and whether excess work is rejected, delayed, or queued.
- **State scope:** an in-memory limiter is local to one process and multiplies the effective quota
  when the service has multiple replicas. A shared/distributed store is needed for a cluster-wide
  quota, with its availability and latency tradeoffs considered.
- **Client/consumer response:** HTTP rejection should use a clear status such as `429 Too Many
  Requests` and, when meaningful, a `Retry-After` value. Kafka backpressure should use consumer
  pause/resume or controlled concurrency; dropping a record is not an acceptable substitute for
  retry or durable handling.
- **Operations:** publish metrics for allowed/rejected work, current usage, and limiter backend
  errors, and ensure limits can be configured for local and deployed environments.

These are design considerations, not behavior currently supplied by this repository.

## Related configuration

The current circuit breaker configuration is in
`ecommerce-payments-service/src/main/resources/application.yml`, and its Kafka retry/dead-letter
configuration is in the Payments `KafkaConfig`. Neither configuration should be described as a
rate limit. The full stack runs a single Payments service by default, but scaling that container
would not create a shared quota without an explicitly shared limiter state store.
