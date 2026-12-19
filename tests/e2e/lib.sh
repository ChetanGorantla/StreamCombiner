# Shared helpers for tests/e2e scenarios (HANDOFF.md 10.3). Source from bash.
# Needs `make up` (Kafka, LocalStack) and a built worker.

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
COMPOSE=(docker compose -f "$ROOT/deploy/docker-compose.yml")
WORKER="${WORKER:-$ROOT/build/ci/streamcombiner-worker}"
S3_ENDPOINT="${S3_ENDPOINT:-http://localhost:4566}"
BROKERS="${BROKERS:-localhost:9092}"
NUM_PARTITIONS="${NUM_PARTITIONS:-16}"

# LocalStack accepts any credentials; never fall back to the instance
# metadata service.
export AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test AWS_REGION=us-east-1
export AWS_EC2_METADATA_DISABLED=true

log() { printf '%s %s\n' "$(date +%H:%M:%S)" "$*" >&2; }
die() { log "FAIL: $*"; exit 1; }

kafka_topics() {
  "${COMPOSE[@]}" exec -T kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 "$@"
}

# Deletes and recreates both input topics, empty.
reset_topics() {
  kafka_topics --delete --topic impressions >/dev/null 2>&1 || true
  kafka_topics --delete --topic clicks >/dev/null 2>&1 || true
  for _ in $(seq 1 60); do
    kafka_topics --list | grep -qxE 'impressions|clicks' || break
    sleep 1
  done
  NUM_PARTITIONS="$NUM_PARTITIONS" "${COMPOSE[@]}" run --rm kafka-init >/dev/null
}

# Prints "partition high_watermark" lines for a topic.
high_watermarks() {
  "${COMPOSE[@]}" exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh \
    --bootstrap-server localhost:9092 --topic "$1" --time -1 |
    awk -F: '{print $2, $3}' | sort -k1,1
}

# write_worker_config FILE RUN_ID [extra core json]
write_worker_config() {
  cat >"$1" <<JSON
{
  "run_id": "$2",
  "brokers": "$BROKERS",
  "s3_endpoint": "$S3_ENDPOINT",
  "dynamodb_endpoint": "$S3_ENDPOINT",
  "core": {
    "num_partitions": $NUM_PARTITIONS,
    "click_window_ms": ${CLICK_WINDOW_MS:-600000},
    "batch_max_records": ${BATCH_N:-5000},
    "batch_max_event_span_ms": ${BATCH_T:-2000},
    "checkpoint_every_batches": ${CHECKPOINT_K:-5}
  }
}
JSON
}

# write_done_patterns FILE: one extended regex per partition that matches
# once its output is complete. The dataset's final batch is cut by the
# impressions sentinel heartbeat, so it ends at the impressions high watermark
# and one short of the clicks high watermark: the clicks sentinel is never
# processed (HANDOFF.md 7.1). Either the writer logs that batch, or (if a
# crash came after its checkpoint committed but before the log line) a
# later life restores at exactly those offsets. A checkpoint commits only
# after every earlier output file (docs/DECISIONS.md D-023).
write_done_patterns() {
  local out="$1"
  : >"$out"
  join <(high_watermarks impressions) <(high_watermarks clicks) |
    while read -r p imp clk; do
      echo "batch_done p=$p seq=[0-9]+ end_imp=$imp end_click=$((clk - 1)) |assigned p$p gen=[0-9]+ batch_seq=[0-9]+ offsets imp=$imp click=$((clk - 1))\$" >>"$out"
    done
  [[ $(wc -l <"$out") -eq $NUM_PARTITIONS ]] || die "expected $NUM_PARTITIONS partitions in $out"
}

# all_done LOG PATTERNS: every partition's output is complete.
all_done() {
  local pat
  while read -r pat; do
    grep -qE -- "$pat" "$1" || return 1
  done <"$2"
}
