#!/usr/bin/env bash
# replay_diff (HANDOFF.md 10.3).
#
#   1. Write a seeded dataset to fresh topics (generator dataset mode).
#   2. Run A: one worker, no faults, until every partition's final batch is
#      written.
#   3. Run B: WORKERS workers (3), with STREAMCOMBINER_FAILPOINTS armed and a
#      random worker killed with -9 every KILL_MIN_S..KILL_MAX_S seconds.
#      Workers are restarted whenever they die and resume from checkpoints;
#      every restart rebalances the group and bumps generations.
#   4. tools/diff-runs A B: same object keys, same bytes, same Redis spend.
#      No nondeterminism_detected and no failed partition in either run.
#
# Knobs (env): IMPRESSIONS, SEED, WORKERS, FAILPOINTS, KILL_MIN_S,
# KILL_MAX_S, MIN_CRASHES, TIMEOUT_S, BATCH_N, BATCH_T, CHECKPOINT_K,
# CLICK_WINDOW_MS.
set -euo pipefail
source "$(dirname "$0")/lib.sh"

IMPRESSIONS="${IMPRESSIONS:-400000}"
SEED="${SEED:-42}"
WORKERS="${WORKERS:-3}"
FAILPOINTS="${FAILPOINTS:-mid_batch:0.01,after_output_put:0.01,after_redis:0.01,after_ckpt_data:0.01,after_ckpt_pointer:0.01}"
KILL_MIN_S="${KILL_MIN_S:-15}"
KILL_MAX_S="${KILL_MAX_S:-25}"
MIN_CRASHES="${MIN_CRASHES:-10}"
STAMP="$(date +%s)"
RUN_A="replay-a-$STAMP"
RUN_B="replay-b-$STAMP"
WORK="$(mktemp -d "${TMPDIR:-/tmp}/replay_diff.XXXXXX")"
log "work dir: $WORK"
trap stop_workers EXIT

[[ -x "$WORKER" ]] || die "worker not built: $WORKER (make cpp-build)"
write_dataset "$SEED" "$IMPRESSIONS" "$WORK"

log "run A ($RUN_A): 1 worker, no faults"
supervise "$RUN_A" "$WORK" a 1 "" 0
log "run B ($RUN_B): $WORKERS workers, failpoints [$FAILPOINTS], kill -9 every ${KILL_MIN_S}-${KILL_MAX_S}s"
supervise "$RUN_B" "$WORK" b "$WORKERS" "$FAILPOINTS" 1

B_LOGS=("$WORK"/b.*.log)
log "run B crashes:"
cat "${B_LOGS[@]}" | grep -o 'FAILPOINT fired: [a-z_]*' | sort | uniq -c >&2 || true
log "  kill -9: $(cat "${B_LOGS[@]}" | grep -c '=== kill -9 ===' || true)"
log "  fenced exits: $(cat "${B_LOGS[@]}" | grep -c "=== exited rc=$EXIT_FENCED ===" || true)"
log "  highest generation: $(cat "${B_LOGS[@]}" | grep -o 'gen=[0-9]*' | cut -d= -f2 | sort -n | tail -1)"
writes_a=$(cat "$WORK"/a.*.log | grep -c 'batch_done ' || true)
writes_b=$(cat "${B_LOGS[@]}" | grep -c 'batch_done ' || true)
log "batch writes: A=$writes_a B=$writes_b ($((writes_b - writes_a)) replayed after crashes and rebalances)"
crashes=$(cat "${B_LOGS[@]}" | grep -cE 'FAILPOINT fired|=== kill -9 ===' || true)
((crashes >= MIN_CRASHES)) || die "run B crashed $crashes times, fewer than MIN_CRASHES=$MIN_CRASHES"

check_clean "$WORK"/a.*.log "${B_LOGS[@]}"
diff_runs "$RUN_A" "$RUN_B"
build_tools "$WORK/bin"
reconcile_clean "$WORK/bin" "$RUN_B" "$WORK/reconcile.txt"
log "PASS replay_diff: $WORKERS workers, $crashes crashes in run B, outputs and spend identical (logs: $WORK)"
