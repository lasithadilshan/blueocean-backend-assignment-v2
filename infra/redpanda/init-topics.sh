#!/usr/bin/env bash
set -euo pipefail

BROKERS="${KAFKA_BROKERS:-redpanda:9092}"
TOPIC="${KAFKA_TOPIC:-ledger-events}"
PARTITIONS="${KAFKA_PARTITIONS:-32}"
RF="${KAFKA_REPLICATION_FACTOR:-1}"
RETENTION_MS="${KAFKA_RETENTION_MS:-259200000}" # 72 hours

if rpk topic describe "$TOPIC" --brokers "$BROKERS" >/dev/null 2>&1; then
  echo "topic '$TOPIC' already exists"
  exit 0
fi

echo "creating topic '$TOPIC' (partitions=$PARTITIONS, rf=$RF, retention_ms=$RETENTION_MS)"
rpk topic create "$TOPIC" \
  --brokers "$BROKERS" \
  --partitions "$PARTITIONS" \
  --replicas "$RF" \
  --topic-config cleanup.policy=delete \
  --topic-config "retention.ms=$RETENTION_MS" \
  --topic-config compression.type=lz4
echo "topic '$TOPIC' created"
