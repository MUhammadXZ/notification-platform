#!/usr/bin/env bash
# Run with the app started with NOTIFICATION_SENDER_FAILURE_RATE=1.0: every send fails.
# Expect 3 attempts (retry topic), then FAILED and a message on the DLQ.
set -euo pipefail
BASE=${BASE:-http://localhost:8080}
psql_q() { docker exec notification-postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc "$1"; }
body='{"channel":"SMS","priority":"NORMAL","recipient":"+10000000","subject":"","body":"Hello","clientId":"smoke-fail","idempotencyKey":"fail-'$(date +%s)'"}'
id=$(curl -fsS -X POST "$BASE/api/v1/notifications" -H 'Content-Type: application/json' -H 'X-Client-ID: smoke-fail' -d "$body" | python3 -c 'import sys,json;print(json.load(sys.stdin)["notificationId"])')
for i in $(seq 1 40); do
  row=$(psql_q "select status||'|'||attempt_number from notification_logs where notification_id='$id' order by created_at desc limit 1")
  [ "$row" = "FAILED|3" ] && break; sleep 2
done
[ "$row" = "FAILED|3" ] || { echo "expected FAILED|3, got '$row'"; exit 1; }
echo "gave up after 3 attempts: $row"
docker exec notification-kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic notifications.dlq --from-beginning --timeout-ms 8000 2>/dev/null | grep -q "$id" \
  && echo "message found on DLQ" || { echo "message not on DLQ"; exit 1; }

# the dead letter is stored and visible through the API
for i in $(seq 1 15); do
  curl -fsS "$BASE/api/v1/dlq" | grep -q "$id" && break; sleep 1
done
curl -fsS "$BASE/api/v1/dlq" | grep -q "$id" || { echo "dead letter not listed by /api/v1/dlq"; exit 1; }
echo "dead letter listed via API"

# replay re-queues it (it fails again because every send fails here, then is dead-lettered again)
code=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$BASE/api/v1/dlq/$id/replay")
[ "$code" = "202" ] || { echo "expected 202 on replay, got $code"; exit 1; }
echo "replay accepted"
code=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$BASE/api/v1/dlq/does-not-exist/replay")
[ "$code" = "404" ] || { echo "expected 404 for unknown id, got $code"; exit 1; }
for i in $(seq 1 40); do
  row=$(psql_q "select status||'|'||attempt_number from notification_logs where notification_id='$id' order by created_at desc limit 1")
  [ "$row" = "FAILED|3" ] && break; sleep 2
done
[ "$row" = "FAILED|3" ] || { echo "replayed message did not run its attempts again: '$row'"; exit 1; }
echo "replayed message ran again and was dead-lettered again"
