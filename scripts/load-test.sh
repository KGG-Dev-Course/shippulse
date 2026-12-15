#!/usr/bin/env bash
# Before/after load test against a seeded local ShipPulse (embedded PostgreSQL + in-process SQS).
#
#   before: V1 schema only (no query indexes) and the tracking cache off
#   after:  the same database migrated to V2, cache on
#
# Usage: scripts/load-test.sh [rate=200] [duration=60s] [shipments=1000000]
set -euo pipefail
cd "$(dirname "$0")/.."

RATE=${1:-200}
DURATION=${2:-60s}
SHIPMENTS=${3:-1000000}
PORT=8200
DATA=data-loadtest
OUT=loadtest-results
SERVICE_JAR=service/target/shippulse-service-1.0.0.jar
LOADTEST_JAR=loadtest/target/shippulse-loadtest-1.0.0.jar

[[ -f $SERVICE_JAR && -f $LOADTEST_JAR ]] || ./mvnw -B -ntp -q package -DskipTests
rm -rf "$DATA" && mkdir -p "$OUT"

start() {  # $@: extra Spring arguments
  java -jar "$SERVICE_JAR" --spring.profiles.active=local --server.port=$PORT \
       --shippulse.local.data-dir=$DATA "$@" > "$OUT/server-$LABEL.log" 2>&1 &
  for _ in $(seq 1 120); do
    curl -sf "http://localhost:$PORT/actuator/health/readiness" > /dev/null && return
    sleep 1
  done
  echo "server did not start; see $OUT/server-$LABEL.log" >&2; exit 1
}
stop() {
  curl -sf -X POST "http://localhost:$PORT/actuator/shutdown" > /dev/null || true
  wait || true
}
trap stop EXIT

LABEL=before
start --spring.flyway.target=1 --spring.cache.type=none
echo "Seeding $SHIPMENTS shipments ..."
curl -sf -X POST "http://localhost:$PORT/api/v1/admin/seed?shipments=$SHIPMENTS&customers=2000"; echo
java -jar "$LOADTEST_JAR" run --base-url "http://localhost:$PORT" --rate "$RATE" --duration "$DURATION" \
     --label "V1 schema, no cache" --out "$OUT/before.json"
stop

LABEL=after   # same data; Flyway applies V2 (CREATE INDEX CONCURRENTLY) on startup
start
java -jar "$LOADTEST_JAR" run --base-url "http://localhost:$PORT" --rate "$RATE" --duration "$DURATION" \
     --label "V2 indexes + cache" --out "$OUT/after.json"
# Headroom: the tuned service at five times the rate.
java -jar "$LOADTEST_JAR" run --base-url "http://localhost:$PORT" --rate "$((RATE * 5))" --duration "$DURATION" --warmup 5s \
     --label "V2 indexes + cache, 5x rate" --out "$OUT/headroom.json"
stop
trap - EXIT

java -jar "$LOADTEST_JAR" compare "$OUT/before.json" "$OUT/after.json" --out docs/benchmarks/load-test.md
