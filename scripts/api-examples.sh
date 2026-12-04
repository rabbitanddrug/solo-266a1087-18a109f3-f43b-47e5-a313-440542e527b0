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
req -X POST "$BASE_URL/jobs/$JOB2_ID/start" \
  -H 'Content-Type: application/json' \
  -d '{"wait": true, "wait_timeout": 10}'
req "http://$PROBE_HOST:$PORT2/health"

step "7) release both jobs — accepted only after process exit + port re-bind"
req -X POST "$BASE_URL/jobs/$JOB_ID/release" | jq '{job_id, port, state}'
req -X POST "$BASE_URL/jobs/$JOB2_ID/release" | jq '{job_id, port, state}'

step "8) ports are free and physically held again"
req "$BASE_URL/ports"

echo
echo "all API example steps passed"
