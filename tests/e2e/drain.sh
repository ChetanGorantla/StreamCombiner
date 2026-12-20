#!/usr/bin/env bash
# drain (HANDOFF.md 6.5, phase 4 "graceful drain"): rolling restarts by
# Admin.Drain, through the dashboard's control API.
#
#   1. Write a seeded dataset to fresh topics.
#   2. Run A: one worker, no faults.
#   3. Run D: WORKERS workers; every DRAIN_EVERY_S seconds one of them is
#      drained (POST /api/workers/w<i>/drain), exits 0 and is restarted, as
#      a deploy would.
#   4. Pass when: at least MIN_DRAINS drains completed with every partition
#      at a checkpointed boundary; each drained partition's next owner
#      resumed exactly there (same batch_seq and offsets: nothing replayed,
#      no batch spans two lives); output and Redis spend of A and D are
#      identical; reconciliation of D is clean.
#
# Knobs (env): IMPRESSIONS, SEED, WORKERS, DRAIN_EVERY_S, MIN_DRAINS,
# TIMEOUT_S, BATCH_N, BATCH_T, CHECKPOINT_K, CLICK_WINDOW_MS.
set -euo pipefail
source "$(dirname "$0")/lib.sh"

# Enough data that run D outlasts MIN_DRAINS drains at DRAIN_EVERY_S: with
# parallel restores (D-052) 4M took run D only ~18 s, room for 2.
IMPRESSIONS="${IMPRESSIONS:-8000000}"
SEED="${SEED:-11}"
WORKERS="${WORKERS:-2}"
DRAIN_EVERY_S="${DRAIN_EVERY_S:-5}"
MIN_DRAINS="${MIN_DRAINS:-3}"
KILL_MIN_S=1 KILL_MAX_S=1 # unused: no kills
SUP_OK_RC="$EXIT_FAILPOINT $EXIT_FENCED 0"
STAMP="$(date +%s)"
RUN_A="drain-a-$STAMP"
RUN_D="drain-d-$STAMP"
WORK="$(mktemp -d "${TMPDIR:-/tmp}/drain.XXXXXX")"
log "work dir: $WORK"
trap live_cleanup EXIT

[[ -x "$WORKER" ]] || die "worker not built: $WORKER (make cpp-build)"
build_tools "$WORK/bin"
write_dataset "$SEED" "$IMPRESSIONS" "$WORK"

log "run A ($RUN_A): 1 worker, no faults"
supervise "$RUN_A" "$WORK" a 1 "" 0

start_dashboard "$WORK/bin" "$RUN_D" "$WORKERS" "$WORK/dashboard.log"
NEXT_DRAIN=$DRAIN_EVERY_S
drain_hook() {
  local elapsed="$1" i
  ((elapsed >= NEXT_DRAIN)) || return 0
  i=$((RANDOM % WORKERS))
  if curl -sf -X POST "http://$DASH_HTTP/api/workers/w$i/drain" -o /dev/null; then
    log "drain requested for w$i at ${elapsed}s"
    echo "=== drain requested ===" >>"$WORK/d.$i.log"
  fi
  NEXT_DRAIN=$((elapsed + DRAIN_EVERY_S))
}
log "run D ($RUN_D): $WORKERS workers, a drain every ${DRAIN_EVERY_S}s"
SUP_HOOK=drain_hook supervise "$RUN_D" "$WORK" d "$WORKERS" "" 0

drains=$(cat "$WORK"/d.*.log | grep -c "drain: every partition is at a checkpointed boundary" || true)
timeouts=$(cat "$WORK"/d.*.log | grep -c "reached no boundary in time" || true)
log "drains completed: $drains (partitions that timed out: $timeouts)"
((drains >= MIN_DRAINS)) || die "only $drains drains completed (want $MIN_DRAINS)"

# Every "drained pN at batch_seq=X offsets imp=I click=C" must be followed,
# in time, by "assigned pN gen=G batch_seq=X offsets imp=I click=C".
sort -s -k1,1 "$WORK"/d.*.log | awk '
  / drained p[0-9]+ at batch_seq=/ {
    p = $4; seq = $6; sub(/batch_seq=/, "", seq)
    want[p] = seq " " $8 " " $9; n++ }
  / assigned p[0-9]+ gen=/ {
    p = $4; seq = $6; sub(/batch_seq=/, "", seq)
    if (p in want) {
      got = seq " " $8 " " $9
      if (got != want[p]) { print "p" p ": drained at " want[p] ", resumed at " got; bad++ }
      else ok++
      delete want[p] } }
  END { printf "handoffs exact: %d of %d drained partitions\n", ok, n; exit bad > 0 }' \
  >"$WORK/handoffs.txt" || { cat "$WORK/handoffs.txt" >&2; die "a drained partition did not resume at its drain checkpoint"; }
log "$(tail -1 "$WORK/handoffs.txt")"

check_clean "$WORK"/a.*.log "$WORK"/d.*.log
diff_runs "$RUN_A" "$RUN_D"
reconcile_clean "$WORK/bin" "$RUN_D" "$WORK/reconcile.txt"
log "PASS drain: $drains drains, output identical to the clean run (logs: $WORK)"
