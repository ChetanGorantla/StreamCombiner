#!/usr/bin/env bash
# Creates the two input topics (HANDOFF.md 3.2) and verifies the properties
# exactly-once depends on: identical partition counts (co-partitioning) and
# broker-stamped LogAppendTime timestamps. Idempotent; fails loudly on drift.
set -euo pipefail

BOOTSTRAP="${BOOTSTRAP:-kafka:19092}"
N="${NUM_PARTITIONS:-16}"
BIN=/opt/kafka/bin

for topic in impressions clicks; do
  "$BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
    --topic "$topic" --partitions "$N" --replication-factor 1 \
    --config message.timestamp.type=LogAppendTime \
    --config retention.ms=259200000
done

partition_count() {
  "$BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --describe --topic "$1" |
    grep -o 'PartitionCount: *[0-9]*' | grep -o '[0-9]*$'
}

imp=$(partition_count impressions)
clk=$(partition_count clicks)
if [[ "$imp" != "$clk" || "$imp" != "$N" ]]; then
  echo "FATAL: partition counts differ: impressions=$imp clicks=$clk expected=$N" >&2
  exit 1
fi

for topic in impressions clicks; do
  cfg=$("$BIN/kafka-configs.sh" --bootstrap-server "$BOOTSTRAP" --describe \
    --entity-type topics --entity-name "$topic")
  for want in message.timestamp.type=LogAppendTime retention.ms=259200000; do
    if ! grep -q "$want" <<<"$cfg"; then
      echo "FATAL: topic $topic is missing $want" >&2
      exit 1
    fi
  done
done

echo "kafka-init: impressions and clicks ready, $N partitions each, LogAppendTime"
