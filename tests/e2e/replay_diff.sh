#!/usr/bin/env bash
# replay_diff (HANDOFF.md 10.3), phase 2 form: one worker throughout.
#
#   1. Write a seeded dataset to fresh topics (generator dataset mode).
#   2. Run A: one worker, no faults, until every partition's final batch is
#      written.
#   3. Run B: the same, with STREAMCOMBINER_FAILPOINTS armed and a kill -9
#      every KILL_MIN_S..KILL_MAX_S seconds; the worker is restarted every
#      time it dies, and resumes from its checkpoints.
#   4. tools/diff-runs A B: same object keys, same bytes. And no
#      nondeterminism_detected in either run.
#
# Knobs (env): IMPRESSIONS, SEED, FAILPOINTS, KILL_MIN_S, KILL_MAX_S,
# MIN_CRASHES, TIMEOUT_S, BATCH_N, BATCH_T, CHECKPOINT_K, CLICK_WINDOW_MS.
set -euo pipefail
source "$(dirname "$0")/lib.sh"

IMPRESSIONS="${IMPRESSIONS:-400000}"
SEED="${SEED:-42}"
FAILPOINTS="${FAILPOINTS:-mid_batch:0.01,after_output_put:0.01,after_redis:0.01,after_ckpt_data:0.01,after_ckpt_pointer:0.01}"
KILL_MIN_S="${KILL_MIN_S:-5}"
KILL_MAX_S="${KILL_MAX_S:-15}"
MIN_CRASHES="${MIN_CRASHES:-10}"
TIMEOUT_S="${TIMEOUT_S:-1800}"
STAMP="$(date +%s)"
RUN_A="replay-a-$STAMP"
RUN_B="replay-b-$STAMP"
WORK="$(mktemp -d "${TMPDIR:-/tmp}/replay_diff.XXXXXX")"
log "work dir: $WORK"

[[ -x "$WORKER" ]] || die "worker not built: $WORKER (make cpp-build)"

log "resetting topics and writing dataset (seed=$SEED, impressions=$IMPRESSIONS)"
reset_topics
(cd "$ROOT" && go run ./generator --mode dataset --brokers "$BROKERS" \
  --seed "$SEED" --impressions "$IMPRESSIONS" --partitions "$NUM_PARTITIONS" \
  --click-window-ms "${CLICK_WINDOW_MS:-600000}" \
  --batch-max-event-span-ms "${BATCH_T:-2000}")
write_done_patterns "$WORK/done.patterns"

# The worker running now, so a failing run (die) does not leave it behind.
pid=""
trap '[[ -n "$pid" ]] && kill -KILL "$pid" 2>/dev/null; true' EXIT

# run_worker RUN_ID LOG FAILPOINTS KILLS(0/1)
run_worker() {
  local run="$1" logf="$2" fps="$3" kills="$4"
  local cfg="$WORK/$run.json" rc deadline next_kill lives=0
  pid=""
  write_worker_config "$cfg" "$run"
  deadline=$((SECONDS + TIMEOUT_S))
  next_kill=$((SECONDS + KILL_MIN_S + RANDOM % (KILL_MAX_S - KILL_MIN_S + 1)))
  while :; do
    if [[ -z "$pid" ]]; then
      lives=$((lives + 1))
      echo "=== life $lives ===" >>"$logf"
      STREAMCOMBINER_FAILPOINTS="$fps" "$WORKER" --config "$cfg" >>"$logf" 2>&1 &
      pid=$!
    fi
    sleep 1
    if all_done "$logf" "$WORK/done.patterns"; then
      kill -TERM "$pid" 2>/dev/null || true
      wait "$pid" || true
      pid=""
      break
    fi
    if ! kill -0 "$pid" 2>/dev/null; then
      rc=0
      wait "$pid" || rc=$?
      echo "=== exited rc=$rc ===" >>"$logf"
      [[ $rc -eq 137 ]] || die "$run: worker exited with $rc (see $logf)"
      pid=""
      continue
    fi
    if ((kills && SECONDS >= next_kill)); then
      kill -KILL "$pid" 2>/dev/null || true
      wait "$pid" || true
      echo "=== kill -9 ===" >>"$logf"
      pid=""
      next_kill=$((SECONDS + KILL_MIN_S + RANDOM % (KILL_MAX_S - KILL_MIN_S + 1)))
    fi
    ((SECONDS < deadline)) || die "$run: not done after ${TIMEOUT_S}s (see $logf)"
  done
  log "$run: done after $lives lives"
}

log "run A ($RUN_A): no faults"
run_worker "$RUN_A" "$WORK/a.log" "" 0
log "run B ($RUN_B): failpoints [$FAILPOINTS], kill -9 every ${KILL_MIN_S}-${KILL_MAX_S}s"
run_worker "$RUN_B" "$WORK/b.log" "$FAILPOINTS" 1

log "run B crashes:"
grep -o 'FAILPOINT fired: [a-z_]*' "$WORK/b.log" | sort | uniq -c >&2 || true
log "  kill -9: $(grep -c '=== kill -9 ===' "$WORK/b.log" || true)"
writes_a=$(grep -c 'batch_done ' "$WORK/a.log" || true)
writes_b=$(grep -c 'batch_done ' "$WORK/b.log" || true)
log "batch writes: A=$writes_a B=$writes_b ($((writes_b - writes_a)) replayed after crashes)"
crashes=$(grep -cE 'FAILPOINT fired|=== kill -9 ===' "$WORK/b.log" || true)
((crashes >= MIN_CRASHES)) || die "run B crashed $crashes times, fewer than MIN_CRASHES=$MIN_CRASHES"

nd=$(cat "$WORK/a.log" "$WORK/b.log" | grep -c "nondeterminism_detected key=" || true)
failed=$(cat "$WORK/a.log" "$WORK/b.log" | grep -c partition_failed || true)
((nd == 0)) || die "nondeterminism_detected $nd times"
((failed == 0)) || die "partition_failed $failed times"

(cd "$ROOT" && go run ./tools/diff-runs --endpoint "$S3_ENDPOINT" "$RUN_A" "$RUN_B") ||
  die "outputs differ"
log "PASS replay_diff: $crashes crashes in run B, outputs identical (logs: $WORK)"
