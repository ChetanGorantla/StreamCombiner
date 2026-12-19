# Shared helpers for tests/e2e scenarios (HANDOFF.md 10.3). Source from bash.
# Needs `make up` (Kafka, LocalStack) and a built worker.

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
COMPOSE=(docker compose -f "$ROOT/deploy/docker-compose.yml")
WORKER="${WORKER:-$ROOT/build/ci/streamcombiner-worker}"
S3_ENDPOINT="${S3_ENDPOINT:-http://localhost:4566}"
BROKERS="${BROKERS:-localhost:9092}"
NUM_PARTITIONS="${NUM_PARTITIONS:-16}"
REDIS_ADDR="${REDIS_ADDR:-localhost:6379}"
# Worker slot i serves Admin gRPC on ADMIN_PORT_BASE+i and /metrics on
# METRICS_PORT_BASE+i, so several workers can share the host.
ADMIN_PORT_BASE="${ADMIN_PORT_BASE:-19100}"
METRICS_PORT_BASE="${METRICS_PORT_BASE:-19200}"
GEN_HTTP="${GEN_HTTP:-127.0.0.1:18081}"
DASH_HTTP="${DASH_HTTP:-127.0.0.1:18080}"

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
    kafka_topics --list | grep -xE 'impressions|clicks' >/dev/null || break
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
  "redis_addr": "$REDIS_ADDR",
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

# all_done PATTERNS LOG...: every partition's output is complete, according
# to the logs of all the run's workers.
all_done() {
  local pats="$1" pat
  shift
  while read -r pat; do
    # grep reads the files itself: `cat | grep -q` would fail under pipefail
    # when grep exits early and cat gets SIGPIPE.
    grep -qE -- "$pat" "$@" || return 1
  done <"$pats"
}

# Exit statuses the supervisor expects: a failpoint (137) or a fenced worker
# (5, HANDOFF.md 6.4); scenarios that drain workers add 0 to SUP_OK_RC.
# Anything else fails the scenario.
EXIT_FAILPOINT=137
EXIT_FENCED=5
SUP_OK_RC="${SUP_OK_RC:-$EXIT_FAILPOINT $EXIT_FENCED}"

SUP_PIDS=()  # worker pid per slot; "" when not running

# Kills every worker the supervisor started (also from an EXIT trap).
stop_workers() {
  local pid
  for pid in ${SUP_PIDS[@]+"${SUP_PIDS[@]}"}; do
    [[ -n "$pid" ]] && kill -CONT "$pid" 2>/dev/null && kill -KILL "$pid" 2>/dev/null
  done
  true
}

# start_worker SLOT CONFIG LOG FAILPOINTS: the slot's own config adds its
# admin and metrics ports and worker id "w<slot>".
start_worker() {
  jq --arg a "127.0.0.1:$((ADMIN_PORT_BASE + $1))" --arg m "127.0.0.1:$((METRICS_PORT_BASE + $1))" \
    --arg id "w$1" '. + {admin_addr: $a, metrics_addr: $m, worker_id: $id}' "$2" >"$2.$1"
  echo "=== life ===" >>"$3"
  STREAMCOMBINER_FAILPOINTS="$4" "$WORKER" --config "$2.$1" >>"$3" 2>&1 &
  SUP_PIDS[$1]=$!
}

# supervise RUN_ID WORKDIR NAME N FAILPOINTS KILLS
#
# Runs N workers for RUN_ID, logging to WORKDIR/NAME.<slot>.log, until every
# partition's output is complete (WORKDIR/done.patterns); then SIGTERM.
# A worker that exits 137 or 5 is restarted, unless its slot is listed in
# SUP_NO_RESTART. With KILLS=1, a random worker gets kill -9 every
# KILL_MIN_S..KILL_MAX_S seconds. Optional hooks, called every second:
# SUP_HOOK ELAPSED_S, and SUP_READY (the run may only finish once it
# returns 0).
supervise() {
  local run="$1" work="$2" name="$3" n="$4" fps="$5" kills="$6"
  local cfg="$work/$run.json" i rc pid start=$SECONDS deadline next_kill
  write_worker_config "$cfg" "$run"
  SUP_PIDS=()
  for ((i = 0; i < n; i++)); do start_worker "$i" "$cfg" "$work/$name.$i.log" "$fps"; done
  deadline=$((SECONDS + ${TIMEOUT_S:-1800}))
  next_kill=$((SECONDS + KILL_MIN_S + RANDOM % (KILL_MAX_S - KILL_MIN_S + 1)))
  while :; do
    sleep 1
    [[ -z "${SUP_HOOK:-}" ]] || "$SUP_HOOK" $((SECONDS - start))
    if all_done "$work/done.patterns" "$work/$name".*.log &&
      { [[ -z "${SUP_READY:-}" ]] || "$SUP_READY"; }; then
      break
    fi
    for ((i = 0; i < n; i++)); do
      pid="${SUP_PIDS[$i]}"
      [[ -n "$pid" ]] || continue
      kill -0 "$pid" 2>/dev/null && continue
      rc=0
      wait "$pid" || rc=$?
      echo "=== exited rc=$rc ===" >>"$work/$name.$i.log"
      [[ " $SUP_OK_RC " == *" $rc "* ]] ||
        die "$run: worker $i exited with $rc (see $work/$name.$i.log)"
      SUP_PIDS[$i]=""
      [[ " ${SUP_NO_RESTART:-} " == *" $i "* ]] ||
        start_worker "$i" "$cfg" "$work/$name.$i.log" "$fps"
    done
    if ((kills && SECONDS >= next_kill)); then
      i=$((RANDOM % n))
      pid="${SUP_PIDS[$i]}"
      if [[ -n "$pid" ]]; then
        kill -KILL "$pid" 2>/dev/null || true
        wait "$pid" || true
        echo "=== kill -9 ===" >>"$work/$name.$i.log"
        start_worker "$i" "$cfg" "$work/$name.$i.log" "$fps"
      fi
      next_kill=$((SECONDS + KILL_MIN_S + RANDOM % (KILL_MAX_S - KILL_MIN_S + 1)))
    fi
    ((SECONDS < deadline)) || die "$run: not done after ${TIMEOUT_S:-1800}s (see $work/$name.*.log)"
  done
  for pid in ${SUP_PIDS[@]+"${SUP_PIDS[@]}"}; do
    [[ -n "$pid" ]] && kill -TERM "$pid" 2>/dev/null
  done
  for pid in ${SUP_PIDS[@]+"${SUP_PIDS[@]}"}; do
    [[ -n "$pid" ]] && { wait "$pid" || true; }
  done
  SUP_PIDS=()
  log "$run: done in $((SECONDS - start))s, $(cat "$work/$name".*.log | grep -c '=== life ===') worker lives"
}

# check_clean LOG...: no nondeterminism and no failed partition.
check_clean() {
  local nd failed
  nd=$(cat "$@" | grep -c "nondeterminism_detected key=" || true)
  failed=$(cat "$@" | grep -c partition_failed || true)
  ((nd == 0)) || die "nondeterminism_detected $nd times"
  ((failed == 0)) || die "partition_failed $failed times"
}

# diff_runs A B: same output keys and bytes, same Redis spend.
diff_runs() {
  (cd "$ROOT" && go run ./tools/diff-runs --endpoint "$S3_ENDPOINT" --redis "$REDIS_ADDR" "$1" "$2") ||
    die "runs $1 and $2 differ"
}

# write_dataset SEED IMPRESSIONS WORKDIR: fresh topics, a dataset, and the
# completion patterns for it.
write_dataset() {
  log "resetting topics and writing dataset (seed=$1, impressions=$2)"
  reset_topics
  (cd "$ROOT" && go run ./generator --mode dataset --brokers "$BROKERS" \
    --seed "$1" --impressions "$2" --partitions "$NUM_PARTITIONS" \
    --click-window-ms "${CLICK_WINDOW_MS:-600000}" \
    --batch-max-event-span-ms "${BATCH_T:-2000}")
  write_done_patterns "$3/done.patterns"
}

# --- live scenarios -------------------------------------------------------

BG_PIDS=()        # generator, dashboard
PAUSED_INFRA=()   # compose services a scenario paused

# build_tools DIR: the generator, dashboard, reconcile and rebuild-spend.
build_tools() {
  mkdir -p "$1"
  (cd "$ROOT" && go build -o "$1/" ./generator ./dashboard ./reconcile/cmd/reconcile ./tools/rebuild-spend)
}

# Stops everything a live scenario started, and unpauses any infra it
# paused (also from an EXIT trap, so a failed scenario leaves no frozen
# LocalStack or Redis behind).
live_cleanup() {
  local svc pid
  for svc in ${PAUSED_INFRA[@]+"${PAUSED_INFRA[@]}"}; do
    "${COMPOSE[@]}" unpause "$svc" >/dev/null 2>&1 || true
  done
  stop_workers
  for pid in ${BG_PIDS[@]+"${BG_PIDS[@]}"}; do kill -TERM "$pid" 2>/dev/null || true; done
  wait 2>/dev/null || true
}

infra_pause() {
  PAUSED_INFRA+=("$1")
  "${COMPOSE[@]}" pause "$1" >/dev/null
}
infra_unpause() {
  "${COMPOSE[@]}" unpause "$1" >/dev/null
  local kept=() svc
  for svc in ${PAUSED_INFRA[@]+"${PAUSED_INFRA[@]}"}; do [[ $svc == "$1" ]] || kept+=("$svc"); done
  PAUSED_INFRA=(${kept[@]+"${kept[@]}"})
}

# start_generator BIN RUN LOG [flags...]: live mode, knobs API on GEN_HTTP.
start_generator() {
  local bin="$1" run="$2" logf="$3"
  shift 3
  "$bin/generator" --mode live --brokers "$BROKERS" --redis "$REDIS_ADDR" --run-id "$run" \
    --http "$GEN_HTTP" --campaigns "$ROOT/generator/campaigns.yaml" \
    --partitions "$NUM_PARTITIONS" --click-window-ms "${CLICK_WINDOW_MS:-600000}" "$@" >"$logf" 2>&1 &
  BG_PIDS+=($!)
  wait_for 30 "the generator API" curl -sf "http://$GEN_HTTP/knobs" -o /dev/null
}

# start_dashboard BIN RUN N LOG: the dashboard over worker slots 0..N-1.
start_dashboard() {
  local workers="" i
  for ((i = 0; i < $3; i++)); do workers+="${workers:+,}w$i=127.0.0.1:$((ADMIN_PORT_BASE + i))"; done
  "$1/dashboard" --http "$DASH_HTTP" --redis "$REDIS_ADDR" --run-id "$2" \
    --generator "http://$GEN_HTTP" --workers "$workers" >"$4" 2>&1 &
  BG_PIDS+=($!)
  wait_for 30 "the dashboard" curl -sf "http://$DASH_HTTP/api/state" -o /dev/null
}

# dash JQ: evaluates a jq filter over the dashboard's current state.
dash() { curl -sf "http://$DASH_HTTP/api/state" | jq -r "$1"; }
# gen_stats JQ: the same over the generator's stats.
gen_stats() { curl -sf "http://$GEN_HTTP/stats" | jq -r "$1"; }
knobs() { curl -sf -X POST "http://$GEN_HTTP/knobs" -d "$1" -o /dev/null || die "knobs $1 refused"; }

# wait_for SECONDS DESCRIPTION COMMAND...
wait_for() {
  local deadline=$((SECONDS + $1)) what="$2"
  shift 2
  until "$@" >/dev/null 2>&1; do
    ((SECONDS < deadline)) || die "timed out waiting for $what"
    sleep 1
  done
}

# reconcile_run BIN RUN OUT: runs reconcile, output to OUT; status 1 unless
# clean.
reconcile_run() {
  "$1/reconcile" --endpoint "$S3_ENDPOINT" --redis "$REDIS_ADDR" --run-id "$2" \
    --lateness-ms "${LATENESS_MS:-5000}" --grace-ms "${GRACE_MS:-10000}" >"$3" 2>&1
}

# reconcile_clean BIN RUN OUT: reconciliation must be clean. It is exact
# while traffic flows (reconcile/check: Redis is read before S3), so no
# retries.
reconcile_clean() {
  reconcile_run "$1" "$2" "$3" || { cat "$3" >&2; die "reconciliation of $2 is not clean"; }
  log "reconcile $2: $(tail -2 "$3" | head -1)"
}

# start_workers RUN WORK N [JQ]: N unsupervised workers (live scenarios
# without crashes), logs WORK/w.<slot>.log; JQ edits the shared config.
start_workers() {
  local cfg="$2/$1.json" i
  write_worker_config "$cfg" "$1"
  if [[ -n "${4:-}" ]]; then jq "$4" "$cfg" >"$cfg.tmp" && mv "$cfg.tmp" "$cfg"; fi
  SUP_PIDS=()
  for ((i = 0; i < $3; i++)); do start_worker "$i" "$cfg" "$2/w.$i.log" ""; done
}

workers_alive() {
  local pid
  for pid in "${SUP_PIDS[@]}"; do kill -0 "$pid" 2>/dev/null || return 1; done
}

# caught_up: the group has settled (every worker the dashboard knows owns a
# partition: a later joiner triggers a rebalance) and every partition is
# RUNNING with both watermark lags in [0, LAG_OK_MS] (lag = wall clock −
# watermark; about L when current).
LAG_OK_MS="${LAG_OK_MS:-10000}"
caught_up() {
  [[ $(dash "[.workers[] | select((.partitions // []) | length == 0)] | length") == 0 ]] &&
    [[ $(dash "[.partitions[] | select(.state == \"RUNNING\" and .imp_lag_ms >= 0 and
    .imp_lag_ms <= $LAG_OK_MS and .click_lag_ms >= 0 and .click_lag_ms <= $LAG_OK_MS)] | length") \
      == "$NUM_PARTITIONS" ]]
}

# batches_done WORK: completed batch writes so far, over all worker logs.
batches_done() { cat "$1"/w.*.log | grep -c "batch_done" || true; }
