#!/usr/bin/env bash
# Creates the Kafka topics described in ARCHITECTURE.md. Safe to run repeatedly.
set -euo pipefail

BOOTSTRAP="${KAFKA_BOOTSTRAP:-kafka:19092}"
KAFKA_TOPICS=/opt/kafka/bin/kafka-topics.sh
DAY_MS=86400000

create_topic() {
  local name="$1" partitions="$2" retention_days="$3"
  "$KAFKA_TOPICS" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
    --topic "$name" \
    --partitions "$partitions" \
    --replication-factor 1 \
    --config "retention.ms=$((retention_days * DAY_MS))"
}

# Instrument-keyed topics must keep the same partition count (co-partitioning).
create_topic trading-orders      6 7
create_topic trade-executions    6 7
create_topic order-cancellations 6 7
create_topic market-events       6 7

create_topic account-events      3 7
create_topic surveillance-alerts 3 30
create_topic dead-letter-events  3 30

"$KAFKA_TOPICS" --bootstrap-server "$BOOTSTRAP" --list
