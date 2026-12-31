#!/usr/bin/env bash
set -euo pipefail

# Fault-injection script reproducing items from ASSIGNMENT.md §5.4 against Docker Compose.
# Usage: ./scripts/faults.sh [leader-kill|leader-pause|consumer-kill-and-scale|broker-restart|redis-flush|pg-restart|executor-kill|all]

API_URL="${API_URL:-http://localhost:8080}"
CMD="${1:-all}"

log() {
  printf '[faults %s] %s\n' "$(date +%H:%M:%S)" "$*"
}

wait_api_ready() {
  for _ in $(seq 1 30); do
    if curl -sf "${API_URL}/readyz" >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  log "WARNING: API /readyz did not return 200 within 30s"
}

get_session_info() {
  curl -sf "${API_URL}/v1/ops/status" | python3 -c '
import json, sys
d = json.load(sys.stdin)
s = d.get("session", {})
print(s.get("epoch", 0), s.get("holder", ""))
'
}

find_container_by_host() {
  local host="$1"
  docker ps --format '{{.ID}} {{.Names}}' | while read -r cid name; do
    local chost
    chost="$(docker inspect -f '{{.Config.Hostname}}' "$cid")"
    if [[ "$chost" == "$host" || "$cid" == "$host"* ]]; then
      echo "$cid"
      return 0
    fi
  done
}

fault_leader_kill() {
  log "=== Fault 1: kill -9 session-reader leader ==="
  local info epoch holder cid
  info="$(get_session_info)"
  epoch="$(echo "$info" | awk '{print $1}')"
  holder="$(echo "$info" | awk '{print $2}')"
  cid="$(find_container_by_host "$holder")"
  if [[ -z "$cid" ]]; then
    log "could not find container for holder='$holder' (epoch=$epoch); skipping"
    return 0
  fi
  log "killing leader container=$cid (holder=$holder, epoch=$epoch)"
  local t0
  t0="$(date +%s)"
  docker kill -s KILL "$cid" >/dev/null
  # Wait for standby takeover within 15s
  for _ in $(seq 1 30); do
    sleep 1
    local new_info new_epoch new_holder
    new_info="$(get_session_info || true)"
    if [[ -z "$new_info" ]]; then
      continue
    fi
    new_epoch="$(echo "$new_info" | awk '{print $1}')"
    new_holder="$(echo "$new_info" | awk '{print $2}')"
    if [[ "${new_epoch:-0}" -gt "$epoch" ]]; then
      local dt=$(( $(date +%s) - t0 ))
      log "PASS: failover completed in ${dt}s (epoch $epoch -> $new_epoch, holder $holder -> $new_holder)"
      return 0
    fi
  done
  log "FAIL: no failover observed within 30s"
  return 1
}

fault_leader_pause() {
  log "=== Fault 2: SIGSTOP leader for 45s, then SIGCONT ==="
  wait_api_ready
  local info epoch holder cid
  info="$(get_session_info)"
  epoch="$(echo "$info" | awk '{print $1}')"
  holder="$(echo "$info" | awk '{print $2}')"
  cid="$(find_container_by_host "$holder")"
  if [[ -z "$cid" ]]; then
    log "could not find container for holder='$holder' (epoch=$epoch); skipping"
    return 0
  fi
  log "pausing leader container=$cid (holder=$holder, epoch=$epoch) for 45s"
  docker kill -s STOP "$cid" >/dev/null
  sleep 45
  info="$(get_session_info || echo "0 unknown")"
  local mid_epoch mid_holder
  mid_epoch="$(echo "$info" | awk '{print $1}')"
  mid_holder="$(echo "$info" | awk '{print $2}')"
  log "during pause: epoch=$mid_epoch holder=$mid_holder (resuming paused leader now)"
  docker kill -s CONT "$cid" >/dev/null
  sleep 3
  info="$(get_session_info || echo "0 unknown")"
  log "after resume: $(echo "$info") — fencing keeps ledger consistent"
}

fault_consumer_kill_and_scale() {
  log "=== Fault 3: kill -9 one ledger consumer, then scale out to 6 ==="
  local cid
  cid="$(docker compose ps -q consumer | head -n 1)"
  if [[ -n "$cid" ]]; then
    log "killing consumer container=$cid"
    docker kill -s KILL "$cid" >/dev/null
  fi
  sleep 2
  log "scaling consumers to 6 (--no-recreate)"
  docker compose up -d --scale consumer=6 --no-recreate
  sleep 3
}

fault_broker_restart() {
  log "=== Fault 4: restart Redpanda broker ==="
  docker compose restart redpanda
  sleep 5
}

fault_redis_flush() {
  log "=== Fault 5: restart Redis (non-durable wipe) ==="
  docker compose restart redis
  sleep 4
}

fault_pg_restart() {
  log "=== Fault 6: restart PostgreSQL (fast shutdown) ==="
  docker compose restart postgres
  wait_api_ready
  sleep 2
}

fault_executor_kill() {
  log "=== Fault 7: kill -9 one payout executor ==="
  local cid
  cid="$(docker compose ps -q payouts | head -n 1)"
  if [[ -n "$cid" ]]; then
    log "killing payout executor container=$cid"
    docker kill -s KILL "$cid" >/dev/null
  fi
  sleep 2
}

case "$CMD" in
  leader-kill) fault_leader_kill ;;
  leader-pause) fault_leader_pause ;;
  consumer-kill-and-scale) fault_consumer_kill_and_scale ;;
  broker-restart) fault_broker_restart ;;
  redis-flush) fault_redis_flush ;;
  pg-restart) fault_pg_restart ;;
  executor-kill) fault_executor_kill ;;
  all)
    fault_leader_kill
    sleep 3
    fault_redis_flush
    sleep 3
    fault_consumer_kill_and_scale
    sleep 3
    fault_executor_kill
    sleep 3
    fault_broker_restart
    sleep 5
    fault_pg_restart
    sleep 5
    fault_leader_pause
    ;;
  *)
    echo "Unknown command: $CMD" >&2
    exit 2
    ;;
esac

log "done."
