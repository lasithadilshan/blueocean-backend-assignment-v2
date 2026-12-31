#!/usr/bin/env bash
set -euo pipefail

# End-to-end verification script running entirely inside Docker Compose.
# Usage: ./scripts/e2e.sh [--with-faults]

WITH_FAULTS=0
if [[ "${1:-}" == "--with-faults" ]]; then
  WITH_FAULTS=1
fi

echo "[e2e] resetting stack and starting fresh ..."
docker compose down -v --remove-orphans
docker compose up --build -d

echo "[e2e] waiting for API /readyz ..."
for i in $(seq 1 60); do
  if curl -sf http://localhost:8080/readyz >/dev/null; then
    echo "[e2e] API ready."
    break
  fi
  if [[ "$i" -eq 60 ]]; then
    echo "[e2e] API failed to become ready" >&2
    exit 1
  fi
  sleep 2
done

if [[ "$WITH_FAULTS" -eq 1 ]]; then
  echo "[e2e] waiting 10s for initial stream flow, then injecting faults ..."
  sleep 10
  ./scripts/faults.sh all
fi

echo "[e2e] waiting for gateway to finish releasing frames ..."
for _ in $(seq 1 180); do
  finished="$(curl -sf http://localhost:7101/status | python3 -c 'import json,sys; print(json.load(sys.stdin)["finished"])')"
  if [[ "$finished" == "True" ]]; then
    echo "[e2e] gateway finished."
    break
  fi
  sleep 5
done

echo "[e2e] running verifier ..."
docker compose --profile tools run --no-deps --rm verify
