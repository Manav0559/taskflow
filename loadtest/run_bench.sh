#!/usr/bin/env bash
# Reproducible local benchmark of POST /v1/jobs (see README "Performance").
#
# Starts a throwaway Postgres container (no volume), builds and runs the api binary
# natively with rate limiting raised out of the way, runs loadtest/api_smoke.js with
# k6 RUNS times, then removes the container. Results land in loadtest/results/.
#
#   RUNS=3 ./loadtest/run_bench.sh
#
# Requires: docker, go, k6. Uses ports 55433 (Postgres) and 18080 (api).
set -euo pipefail

cd "$(dirname "$0")/.."
RUNS="${RUNS:-3}"
PG_NAME="taskflow-bench-pg"
PG_PORT="${PG_PORT:-55433}"
API_ADDR="127.0.0.1:${API_PORT:-18080}"
OUT="loadtest/results"
SECRET="bench-secret"
mkdir -p "$OUT"
BIN="$(mktemp -d)"

cleanup() {
  [[ -n "${API_PID:-}" ]] && kill "$API_PID" 2>/dev/null && wait "$API_PID" 2>/dev/null || true
  docker rm -f "$PG_NAME" >/dev/null 2>&1 || true
  rm -rf "$BIN"
}
trap cleanup EXIT

docker run -d --rm --name "$PG_NAME" -p "$PG_PORT:5432" \
  -e POSTGRES_USER=taskflow -e POSTGRES_PASSWORD=taskflow -e POSTGRES_DB=taskflow \
  postgres:16-alpine >/dev/null
until docker exec "$PG_NAME" pg_isready -U taskflow -d taskflow >/dev/null 2>&1; do sleep 0.5; done
sleep 1

go build -o "$BIN/api" ./cmd/api
DATABASE_URL="postgres://taskflow:taskflow@127.0.0.1:${PG_PORT}/taskflow?sslmode=disable" \
JWT_SECRET="$SECRET" HTTP_ADDR="$API_ADDR" METRICS_ADDR=127.0.0.1:0 \
RATE_LIMIT_RPS=1000000 RATE_LIMIT_BURST=1000000 \
OTEL_EXPORTER_OTLP_ENDPOINT= REDIS_ADDR= REPLICA_DATABASE_URL= \
  "$BIN/api" >"$OUT/api.log" 2>&1 &
API_PID=$!
until curl -fsS "http://$API_ADDR/healthz" >/dev/null 2>&1; do sleep 0.2; done

TOKEN="$(go run ./scripts/mint-token -secret "$SECRET")"
for i in $(seq 1 "$RUNS"); do
  echo "=== run $i/$RUNS ==="
  TASKFLOW_TOKEN="$TOKEN" TASKFLOW_BASE_URL="http://$API_ADDR" \
    k6 run --quiet \
      --summary-trend-stats="avg,min,med,p(90),p(95),p(99),max" \
      --summary-export="$OUT/run$i.json" \
      loadtest/api_smoke.js | tee "$OUT/run$i.txt"
done
