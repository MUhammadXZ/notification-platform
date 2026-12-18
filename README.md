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

**Priority**  
Each routed message carries a `priority` header (HIGH / NORMAL / LOW). Dedicated
priority lanes (separate topics or partitions with their own consumers) are not
implemented yet, so a priority does not currently jump the queue.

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
- CI also boots the real stack (Postgres, Redis, Kafka) and runs `e2e/smoke.sh`: POST → outbox → Kafka → routing → channel consumer, plus duplicate rejection.

## Known limitations

- Channel senders are **simulated** (they log instead of calling an email/SMS/push provider); the circuit breakers wrap that call, so the failure path is covered by unit tests, not real provider outages.
- No priority lanes yet (see above).
- The dedup key is written before routing and rate limiting, so a message that was rate-limited is also treated as a duplicate if the client retries it with the same idempotency key.
- The outbox publisher polls every 5 s and is at-least-once; consumers are not idempotent beyond the Redis dedup.
- `notifications.retry` and `notifications.dlq` topics exist but nothing consumes them yet.
- No tracing or metrics endpoint is wired (only `health` and `info`).
