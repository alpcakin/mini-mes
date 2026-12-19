#!/usr/bin/env bash
# Chaos scenarios for the Compose system. Each scenario breaks one part while
# plc-sim produces, repairs it, and then checks that no data was lost.
#
#   ./scripts/chaos.sh erp-down        # the order system hangs for 60 s
#   ./scripts/chaos.sh erp-flaky       # half of the reports fail for 60 s
#   ./scripts/chaos.sh wms-down        # the warehouse system stops for 30 s
#   ./scripts/chaos.sh wms-slow        # WMS answers after 2 s, over the time limit
#   ./scripts/chaos.sh processor-crash # kill -9 of the processor
#   ./scripts/chaos.sh kafka-restart
#   ./scripts/chaos.sh mosquitto-restart
#   ./scripts/chaos.sh db-restart
#   ./scripts/chaos.sh check           # only the checks
#
# Set COMPOSE_PROJECT_NAME if the system runs under another project name.
set -euo pipefail
cd "$(dirname "$0")/.."

dc() { docker compose "$@"; }
sql() { dc exec -T postgres psql -U mes -Atc "$1"; }
step() { printf '\n== %s\n' "$*"; }
breaker() { curl -fsS localhost:9090/api/v1/query --data-urlencode 'query=max by (state) (mes_wms_breaker_state) == 1' |
  sed -n 's/.*"state":"\([a-z_]*\)".*/\1/p'; }

wait_for_outbox() {
  for _ in $(seq 1 60); do
    [ "$(sql 'SELECT count(*) FROM outbox WHERE sent_at IS NULL')" = 0 ] && return 0
    sleep 2
  done
  echo "FAIL: reports still wait in the outbox" >&2
  return 1
}

check() {
  step "Checks"
  wait_for_outbox
  local fail=0
  # Each finished or scrap pack has exactly one production report.
  local missing
  missing=$(sql "SELECT count(*) FROM products p WHERE p.kind = 'pack' AND p.state IN ('finished', 'scrap')
    AND (SELECT count(*) FROM outbox o WHERE o.serial = p.serial) <> 1")
  echo "packs without exactly one report: $missing"
  [ "$missing" = 0 ] || fail=1
  # The order system counted each report once. The line still runs, so a
  # report can be on its way: try a few times.
  local mes erp
  for _ in 1 2 3 4 5; do
    mes=$(sql "SELECT count(*) FROM outbox WHERE sent_at IS NOT NULL")
    erp=$(curl -fsS localhost:8081/production-reports | grep -o '"[a-z_]*":[0-9]*' | cut -d: -f2 | paste -sd+ - | bc)
    [ "$mes" = "${erp:-0}" ] && break
    sleep 1
  done
  echo "sent reports in the MES: $mes, reports in the order system: ${erp:-0}"
  [ "$mes" = "${erp:-0}" ] || { echo "(the numbers differ if erp-sim restarted: it keeps reports in memory only)"; fail=1; }
  # The history agrees with the product state.
  local bad
  bad=$(sql "SELECT count(*) FROM products p WHERE p.state = 'finished' AND p.kind = 'pack'
    AND NOT EXISTS (SELECT 1 FROM events e WHERE e.serial = p.serial AND e.type = 'finished' AND e.station = 'final_test')")
  echo "finished packs without a final test: $bad"
  [ "$bad" = 0 ] || fail=1
  if [ "$fail" = 0 ]; then echo "PASS"; else echo "FAIL"; return 1; fi
}

case "${1:-}" in
  erp-down)
    step "Pause erp-sim for 60 s (it does not answer at all)"
    dc pause erp-sim
    sleep 60
    echo "unsent reports: $(sql 'SELECT count(*) FROM outbox WHERE sent_at IS NULL')"
    dc unpause erp-sim
    check ;;
  erp-flaky)
    step "erp-sim fails half of the requests for 60 s"
    curl -fsS -X PUT localhost:8081/faults -d '{"error_rate":0.5}'
    sleep 60
    curl -fsS -X PUT localhost:8081/faults -d '{"error_rate":0}'
    check ;;
  wms-down)
    step "Stop wms-sim for 30 s"
    dc stop wms-sim
    sleep 30
    echo "breaker state: $(breaker)"
    dc start wms-sim
    sleep 20
    echo "breaker state: $(breaker)"
    check ;;
  wms-slow)
    step "wms-sim answers after 2 s for 30 s"
    curl -fsS -X PUT localhost:9104/faults -d '{"delay":"2s"}'
    sleep 30
    echo "breaker state: $(breaker)"
    curl -fsS -X PUT localhost:9104/faults -d '{"delay":"0s"}'
    sleep 20
    check ;;
  processor-crash)
    step "kill -9 the processor, start it after 10 s"
    dc kill -s KILL processor
    sleep 10
    dc start processor
    sleep 30
    check ;;
  kafka-restart)
    step "Restart Kafka"
    dc restart kafka
    sleep 40
    check ;;
  mosquitto-restart)
    step "Restart Mosquitto (it saves kept messages to disk)"
    dc restart mosquitto
    sleep 30
    check ;;
  db-restart)
    step "Restart PostgreSQL"
    dc restart postgres
    sleep 30
    check ;;
  check)
    check ;;
  *)
    sed -n '2,16p' "$0"
    exit 2 ;;
esac
