---

![Java](https://img.shields.io/badge/Java-17-orange)
![Spring Boot](https://img.shields.io/badge/Spring_Boot-4.0-green)
![Kafka](https://img.shields.io/badge/Apache_Kafka-7.5-black)
![CI](https://github.com/MUhammadXZ/notification-platform/actions/workflows/ci.yml/badge.svg)

# Notification Orchestrator

Async notification delivery over Kafka with deduplication,
rate limiting, and circuit breakers across email, SMS, and push.

## Architecture

```mermaid
flowchart TD
    Client -->|POST /notifications| API
    API -->|atomic write| DB[(PostgreSQL\nOutbox + Log)]
    DB -->|every 5s| Publisher
    Publisher --> Kafka
    Kafka --> Orchestrator
    Orchestrator -->|SET NX 24h TTL| Redis{Dedup + Rate limit}
    Redis -->|pass| Router
    Router --> Email[notifications.email]
    Router --> SMS[notifications.sms]
    Router --> Push[notifications.push]
    Email -->|Resilience4j CB| EmailConsumer
    SMS -->|Resilience4j CB| SmsConsumer
    Push -->|Resilience4j CB| PushConsumer
```

## Engineering decisions

**Transactional Outbox**  
NotificationLog and OutboxEvent written in one Postgres transaction.
Scheduler publishes unpublished events every 5s.
Crash mid-flight — nothing lost, retries on restart.

**Idempotency**  
Redis `SET NX` with 24h TTL. One atomic operation.
No GET-then-SET race condition under concurrent load.

**Circuit breakers**  
Resilience4j trips at 15% error rate over a 10-call sliding window.
Half-open state probes with 3 trial calls before closing.
Prevents thundering herd on provider recovery.

**Priority lanes**  
HIGH messages go to dedicated `notifications.<channel>.high` topics with their own
consumer threads, so an OTP does not wait behind a backlog of normal traffic.

**Rate limiting**  
Sliding window, 100 requests per rolling 60 s per client, implemented as one atomic Lua script on a Redis sorted set.

**Retry and DLQ**  
A failed send goes to `notifications.retry` (exponential backoff), is re-queued on its
channel lane, and after 3 attempts lands on `notifications.dlq` with the log row
marked FAILED. Dead letters are stored in Postgres; `GET /api/v1/dlq` lists them and
`POST /api/v1/dlq/{notificationId}/replay` re-queues one as a fresh first attempt.
These endpoints have no authentication yet, so keep them internal.

## Stack

Java 17 · Spring Boot 4.0 · Apache Kafka · PostgreSQL 15 · Redis 7 · Resilience4j · Docker

## 🚀 Running Locally

```bash
cp .env.example .env        # set POSTGRES_* and REDIS_PASSWORD
docker compose up -d
./mvnw spring-boot:run

curl -i -X POST localhost:8080/api/v1/notifications \
  -H 'Content-Type: application/json' -H 'X-Client-ID: demo' \
  -d '{"channel":"EMAIL","priority":"HIGH","recipient":"a@b.c","subject":"Hi","body":"Hello","clientId":"demo","idempotencyKey":"k-1"}'
```

The response is `202` with a `notificationId`; within a few seconds the row in
`notification_logs` moves PENDING → SENT.

## Testing

- `mvn test`: unit tests for dedup, rate limiting, routing, the outbox write and the circuit-breaker policy (15% / 10 calls / 3 half-open trials).
- CI also boots the real stack (Postgres, Redis, Kafka) and runs `e2e/smoke.sh` (POST → outbox → Kafka → HIGH lane → consumer, duplicate rejection, validation) and `e2e/smoke-failure.sh` (every send fails → 3 attempts → FAILED + message on the DLQ).

## Known limitations

- **Email is real** (SMTP; Mailpit in the compose file, set `NOTIFICATION_SENDER_EMAIL_HOST/PORT/FROM` for another relay). It is plain SMTP without auth/TLS, so a hosted provider needs that added. **SMS and push are still simulated** (no provider); `NOTIFICATION_SENDER_FAILURE_RATE` injects failures to exercise retry, DLQ and the breakers.
- Retry backoff is exponential but runs on a single consumer thread (it blocks the retry topic while sleeping). Dead-letter endpoints are unauthenticated.
- Delivery is at-least-once. A redelivered message that was already SENT is skipped, but a crash between the provider call and the status update can still produce one duplicate send.
- Rate limiting is a sliding window (Redis sorted set + Lua), counted per client on arrival, so duplicates and rejected messages count too.
- No tracing or metrics endpoint is wired (only `health` and `info`).
