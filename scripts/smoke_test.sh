#!/usr/bin/env bash
#
# End to end check of a running Compose stack that uses mock feeds.
#
#   docker compose up -d --build && ./scripts/smoke_test.sh
#
# Set SMOKE_STOP=1 to also stop the services and check that they exit cleanly.
#
set -euo pipefail
cd "$(dirname "$0")/.."

API_URL="${API_URL:-http://localhost:8000}"
PROMETHEUS_URL="${PROMETHEUS_URL:-http://localhost:9090}"
TIMEOUT="${SMOKE_TIMEOUT_SECONDS:-180}"
if [ -z "${API_KEY:-}" ] && [ -f .env ]; then
  API_KEY=$(sed -n 's/^API_KEY=//p' .env | tail -1)
fi
AUTH=()
if [ -n "${API_KEY:-}" ]; then
  AUTH=(-H "X-API-Key: ${API_KEY}")
fi

api() {
  curl -fsS --max-time 10 ${AUTH[@]+"${AUTH[@]}"} "$@"
}

# holds EXPRESSION: true if the Python expression holds for the JSON on stdin (d).
holds() {
  python3 -c 'import json, sys
d = json.load(sys.stdin)
sys.exit(0 if eval(sys.argv[1]) else 1)' "$1"
}

# json PATH EXPRESSION: check an API response.
json() {
  api "${API_URL}$1" | holds "$2"
}

# check DESCRIPTION COMMAND...: retry until the command succeeds or time is up.
check() {
  local what=$1
  shift
  local deadline=$((SECONDS + TIMEOUT))
  until "$@" >/dev/null 2>&1; do
    if ((SECONDS >= deadline)); then
      echo "FAIL  ${what}" >&2
      "$@" >&2 || true
      exit 1
    fi
    sleep 3
  done
  echo "ok    ${what}"
}

kafka_has_messages() {
  docker compose exec -T kafka kafka-console-consumer \
    --bootstrap-server kafka:29092 --topic "$1" \
    --from-beginning --max-messages 1 --timeout-ms 10000 | grep '"symbol"'
}

targets_up() {
  api "${PROMETHEUS_URL}/api/v1/targets" | holds \
    'len(d["data"]["activeTargets"]) == 4 and all(t["health"] == "up" for t in d["data"]["activeTargets"])'
}

subscriptions_work() {
  local id
  id=$(api -X POST "${API_URL}/subscriptions" \
    -H "Content-Type: application/json" \
    -d '{"symbol": "NFLX", "asset_class": "equity", "service_name": "smoke-test"}' |
    python3 -c 'import json, sys; print(json.load(sys.stdin)["id"])') || return 1
  api -X DELETE "${API_URL}/subscriptions/${id}"
}

# no_losses SERVICE PORT: no failed writes and no dropped items so far.
no_losses() {
  local metrics
  metrics=$(docker compose exec -T "$1" python -c "import urllib.request
print(urllib.request.urlopen('http://localhost:$2/metrics').read().decode())") || return 1
  ! grep -E '^datasync_(sink_errors|alt_errors|dropped|kafka_delivery_failures)_total(\{.*\})? [1-9]' <<<"${metrics}"
}

never_restarted() {
  [ "$(docker inspect -f '{{.RestartCount}}' "$(docker compose ps -q "$1")")" = 0 ]
}

# stopped_cleanly SERVICE ALLOWED_EXIT_CODES
stopped_cleanly() {
  local code
  code=$(docker inspect -f '{{.State.ExitCode}}' "$(docker compose ps -a -q "$1")")
  echo "$1 exited with ${code}"
  [[ " $2 " == *" ${code} "* ]]
}

check "API, database and cache are healthy" json /health 'd["status"] == "ok"'
check "daily history exists" json "/bars/AAPL?timeframe=1d" 'len(d["bars"]) >= 30'
check "equity ticks are stored" json /ticks/AAPL 'd["count"] > 0'
check "crypto ticks are stored" json /ticks/BTC/USD 'd["count"] > 0'
check "the latest price is served" json /price/AAPL 'float(d["price"]) > 0'
check "live minute bars are stored" json "/bars/AAPL?timeframe=1m" 'len(d["bars"]) > 0'
check "alternative data is stored" json /alt-data/AAPL 'd["count"] > 0'
check "subscriptions can be added and removed" subscriptions_work
check "Kafka receives equity messages" kafka_has_messages market.ticks.equities
check "Kafka receives crypto messages" kafka_has_messages market.ticks.crypto
check "Kafka receives alternative data" kafka_has_messages datasync.alt-data
check "Prometheus scrapes every service" targets_up

# These are not retried into passing: a loss stays counted.
TIMEOUT=0
check "ingest has lost nothing" no_losses ingest 9100
check "alt-data has lost nothing" no_losses alt-data 9101
for service in api ingest alt-data; do
  check "${service} never restarted" never_restarted "${service}"
done

if [ "${SMOKE_STOP:-0}" = 1 ]; then
  docker compose stop api ingest alt-data
  # Uvicorn may report the signal it was stopped with (143).
  check "api stops cleanly" stopped_cleanly api "0 143"
  check "ingest stops cleanly" stopped_cleanly ingest "0"
  check "alt-data stops cleanly" stopped_cleanly alt-data "0"
fi

echo "Smoke test passed."
