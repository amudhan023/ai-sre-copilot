#!/usr/bin/env bash
# Create all required Kafka topics. Safe to re-run (--if-not-exists).
set -euo pipefail

BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-localhost:9092}"
PARTITIONS=3
REPLICATION=1

TOPICS=(
  alerts
  logs
  metrics
  traces
  deployments
  kubernetes-events
  incidents
  alerts-dlq
  logs-dlq
  metrics-dlq
  traces-dlq
)

echo "==> Waiting for Kafka broker at ${BOOTSTRAP}..."
max_attempts=30
attempt=0
until kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --list &>/dev/null; do
  attempt=$(( attempt + 1 ))
  if [[ ${attempt} -ge ${max_attempts} ]]; then
    echo "ERROR: Kafka not reachable after ${max_attempts} attempts. Exiting."
    exit 1
  fi
  echo "  Kafka not ready yet (attempt ${attempt}/${max_attempts}). Retrying in 5s..."
  sleep 5
done

echo "==> Kafka is ready. Creating topics..."

for topic in "${TOPICS[@]}"; do
  # DLQ topics get only 1 partition
  if [[ "${topic}" == *"-dlq" ]]; then
    parts=1
  else
    parts=${PARTITIONS}
  fi

  kafka-topics.sh \
    --bootstrap-server "${BOOTSTRAP}" \
    --create \
    --if-not-exists \
    --topic "${topic}" \
    --partitions "${parts}" \
    --replication-factor "${REPLICATION}" \
    --config retention.ms=604800000 \
    --config cleanup.policy=delete

  echo "  [OK] ${topic} (partitions=${parts})"
done

echo ""
echo "==> All topics created."
kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --list
