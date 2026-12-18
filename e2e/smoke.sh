#!/usr/bin/env bash
# End-to-end check against a running app + compose stack.
set -euo pipefail
BASE=${BASE:-http://localhost:8080}
KEY="smoke-$(date +%s)"
body='{"channel":"EMAIL","priority":"HIGH","recipient":"a@b.c","subject":"Hi","body":"Hello","clientId":"smoke","idempotencyKey":"'$KEY'"}'
psql_q() { docker exec notification-postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc "$1"; }

resp=$(curl -fsS -X POST "$BASE/api/v1/notifications" -H 'Content-Type: application/json' -H 'X-Client-ID: smoke' -d "$body")
id=$(echo "$resp" | python3 -c 'import sys,json;print(json.load(sys.stdin)["notificationId"])')
echo "accepted $id"

for i in $(seq 1 30); do
  st=$(psql_q "select status from notification_logs where notification_id='$id' order by created_at desc limit 1")
  [ "$st" = "SENT" ] && break; sleep 2
done
[ "$st" = "SENT" ] || { echo "expected SENT, got '$st'"; exit 1; }
echo "delivered: SENT"

# same idempotency key again must be rejected by dedup
resp2=$(curl -fsS -X POST "$BASE/api/v1/notifications" -H 'Content-Type: application/json' -H 'X-Client-ID: smoke' -d "$body")
id2=$(echo "$resp2" | python3 -c 'import sys,json;print(json.load(sys.stdin)["notificationId"])')
for i in $(seq 1 30); do
  o=$(psql_q "select outcome from notification_logs where notification_id='$id2' order by created_at desc limit 1")
  [ "$o" = "DEDUPLICATED" ] && break; sleep 2
done
[ "$o" = "DEDUPLICATED" ] || { echo "expected DEDUPLICATED, got '$o'"; exit 1; }
echo "duplicate rejected: DEDUPLICATED"

# validation
code=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$BASE/api/v1/notifications" -H 'Content-Type: application/json' -H 'X-Client-ID: smoke' -d '{}')
[ "$code" = "400" ] || { echo "expected 400, got $code"; exit 1; }
echo "validation ok"
