#!/usr/bin/env bash
# Executable API walkthrough for the loopback port allocator.
#
# Defaults target the docker-compose service from inside the container:
#   docker compose up -d --build
#   docker compose exec allocator /srv/scripts/api-examples.sh
#
# Local (non-Docker) run:
#   BASE_URL=http://127.0.0.1:8000 ./scripts/api-examples.sh
#
# Override: BASE_URL=... ; worker probe host defaults to 127.0.0.1.
set -euo pipefail

BASE_URL="${BASE_URL:-http://127.0.0.1:8000}"
PROBE_HOST="${PROBE_HOST:-127.0.0.1}"

step() { printf '\n\033[1;36m== %s ==\033[0m\n' "$*"; }
req() { curl -fsS "$@"; echo; }

step "service liveness + pool view (all ports physically held)"
req "$BASE_URL/healthz"
req "$BASE_URL/ports"

step "1) allocate a port"
JOB=$(req -X POST "$BASE_URL/jobs/allocate")
echo "$JOB" | jq .
JOB_ID=$(echo "$JOB" | jq -r .job_id)
PORT=$(echo "$JOB" | jq -r .port)
echo "leased port=$PORT for job=$JOB_ID"

step "2) client may try connecting early — connection refused (nothing listening yet)"
if curl -sS --max-time 2 "http://$PROBE_HOST:$PORT/health" >/dev/null 2>&1; then
  echo "UNEXPECTED: early connect succeeded" >&2; exit 1
else
  echo "OK: early connect refused as expected"
fi

step "3) start a SLOW worker (2s startup delay) and wait for READY"
req -X POST "$BASE_URL/jobs/$JOB_ID/start" \
  -H 'Content-Type: application/json' \
  -d '{"startup_delay": 2.0, "wait": true, "wait_timeout": 15}'

step "4) client now gets an answer identifying THIS process instance"
req "http://$PROBE_HOST:$PORT/health"

step "5) failure path: allocate another job and force a pre-listen failure"
JOB2=$(req -X POST "$BASE_URL/jobs/allocate")
JOB2_ID=$(echo "$JOB2" | jq -r .job_id)
PORT2=$(echo "$JOB2" | jq -r .port)
echo "second job=$JOB2_ID port=$PORT2"
FAIL_BODY=$(mktemp)
if curl -sS -f -X POST "$BASE_URL/jobs/$JOB2_ID/start" \
  -H 'Content-Type: application/json' \
  -d '{"fail_before_listen": true, "wait": true, "wait_timeout": 10}' \
  >"$FAIL_BODY" 2>/dev/null; then
  echo "UNEXPECTED: failing start returned 2xx" >&2; exit 1
else
  echo "OK: failing start rejected with HTTP 502, body:"
  jq . "$FAIL_BODY"
fi
req "$BASE_URL/jobs/$JOB2_ID" | jq '{state, error}'

step "6) retry on the SAME port with a healthy worker (port is retained on failure)"
START2=$(req -X POST "$BASE_URL/jobs/$JOB2_ID/start" \
  -H 'Content-Type: application/json' \
  -d '{"wait": true, "wait_timeout": 10}')
echo "$START2" | jq .
INST2=$(echo "$START2" | jq -r .instance_id)
req "http://$PROBE_HOST:$PORT2/health"

# wait until the drill status reports exactly the expected stalled count
wait_stalled() {
  local want=$1 i status
  for i in $(seq 1 50); do
    status=$(req "$BASE_URL/jobs/$JOB2_ID/drill?instance_id=$INST2")
    if [ "$(echo "$status" | jq -r .stalled)" = "$want" ]; then
      echo "$status" | jq .
      return 0
    fi
    sleep 0.1
  done
  echo "UNEXPECTED: stalled count never reached $want" >&2
  echo "$status" | jq . >&2
  exit 1
}

step "7) drill: stall the sample route for at most 2 responses at once"
req -X POST "$BASE_URL/jobs/$JOB2_ID/drill/open" \
  -H 'Content-Type: application/json' \
  -d "{\"instance_id\": \"$INST2\", \"max_stalled\": 2}" | jq .

step "8) two clients get headers + first segment, then wait for release"
CLIENT_A=$(mktemp); CLIENT_B=$(mktemp)
curl -sS -N --max-time 30 "http://$PROBE_HOST:$PORT2/drill/sample" >"$CLIENT_A" &
PID_A=$!
curl -sS -N --max-time 30 "http://$PROBE_HOST:$PORT2/drill/sample" >"$CLIENT_B" &
PID_B=$!
# both clients must have their first segment before the drill reports 2
for _ in $(seq 1 50); do
  grep -q first-segment "$CLIENT_A" 2>/dev/null && grep -q first-segment "$CLIENT_B" 2>/dev/null && break
  sleep 0.1
done
echo "client A partial body:"; cat "$CLIENT_A"
echo "client B partial body:"; cat "$CLIENT_B"
wait_stalled 2

step "9) the stall budget is full: a third request is answered in full at once"
curl -sS --max-time 2 "http://$PROBE_HOST:$PORT2/drill/sample" | tail -1
echo "OK: third request did not wait"

step "10) health check still answers while 2 responses are stalled"
curl -sS --max-time 2 "http://$PROBE_HOST:$PORT2/health" | jq .

step "11) a timed-out client closes its connection and frees its slot"
# Kill client A outright: that is exactly what a CI client-side timeout does.
# (A *new* request while both slots are held would be bypassed, not stalled.)
kill "$PID_A" 2>/dev/null || true
wait "$PID_A" 2>/dev/null || true
wait_stalled 1
echo "OK: client A's slot was freed once its connection closed"
CLIENT_C=$(mktemp)
curl -sS -N --max-time 30 "http://$PROBE_HOST:$PORT2/drill/sample" >"$CLIENT_C" &
PID_C=$!
for _ in $(seq 1 50); do grep -q first-segment "$CLIENT_C" 2>/dev/null && break; sleep 0.1; done
wait_stalled 2
echo "OK: the freed slot went to the next request, which stalls again"

step "12) release: still-open clients finish their body on the same connection"
req -X POST "$BASE_URL/jobs/$JOB2_ID/drill/release" \
  -H 'Content-Type: application/json' \
  -d "{\"instance_id\": \"$INST2\"}" | jq .
for pid in "$PID_B" "$PID_C"; do wait "$pid" || true; done
for f in "$CLIENT_B" "$CLIENT_C"; do
  grep -q "DRILL-SAMPLE END" "$f" || { echo "UNEXPECTED: client $f did not finish" >&2; exit 1; }
done
echo "OK: the two still-open connections received the remaining body and END"
wait_stalled 0
req -X GET "$BASE_URL/jobs/$JOB2_ID/drill?instance_id=$INST2" | jq .

step "13) new requests after release get the whole body immediately"
curl -sS --max-time 2 "http://$PROBE_HOST:$PORT2/drill/sample" | tail -1

step "14) stale instance: control requests for a replaced instance are rejected"
BAD="$BASE_URL/jobs/$JOB2_ID/drill?instance_id=deadbeefdeadbeef"
if curl -sS -f "$BAD" >/dev/null 2>&1; then
  echo "UNEXPECTED: stale instance accepted" >&2; exit 1
else
  echo "OK: stale instance control request rejected (HTTP 409)"
fi

step "15) after release, the old instance's control requests are rejected too"
req -X POST "$BASE_URL/jobs/$JOB2_ID/release" | jq '{job_id, port, state}'
curl -sS -o /dev/null -w 'drill status -> HTTP %{http_code}\n' \
  "$BASE_URL/jobs/$JOB2_ID/drill?instance_id=$INST2" || true
req -X POST "$BASE_URL/jobs/$JOB_ID/release" | jq '{job_id, port, state}'

step "16) ports are free and physically held again"
req "$BASE_URL/ports"

echo
echo "all API example steps passed"
