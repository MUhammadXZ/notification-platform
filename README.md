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

**Rate limiting**  
Redis `INCR + EXPIRE` — 100 req/min per client.
Known tradeoff: boundary burst at window edge allows 200 req in 2 seconds.
Token bucket eliminates this — left visible as a deliberate tradeoff.

**Circuit breakers**  
Resilience4j trips at 15% error rate over a 10-call sliding window.
Half-open state probes with 3 trial calls before closing.
Prevents thundering herd on provider recovery.

**Priority lanes**  
HIGH messages go to dedicated `notifications.<channel>.high` topics with their own
consumer threads, so an OTP does not wait behind a backlog of normal traffic.

**Retry and DLQ**  
A failed send goes to `notifications.retry` (fixed backoff), is re-queued on its
channel lane, and after 3 attempts lands on `notifications.dlq` with the log row
marked FAILED.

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

- Channel senders are **simulated** (`SimulatedChannelSender` logs instead of calling a provider). Failures can be injected with `NOTIFICATION_SENDER_FAILURE_RATE` to exercise retry, DLQ and the breakers; plug a real provider in by implementing `ChannelSender`.
- Retry backoff is a fixed delay on a single consumer thread, not exponential, and nothing consumes the DLQ yet.
- Delivery is at-least-once: the outbox publisher polls every 5 s and the channel consumers are not idempotent, so a redelivered message can be sent twice.
- Rate limiting is a fixed window (a client can burst up to 2x the limit across a window boundary).
- No tracing or metrics endpoint is wired (only `health` and `info`).
