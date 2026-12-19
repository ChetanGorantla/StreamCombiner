#!/usr/bin/env bash
# zombie (HANDOFF.md 10.3 and 6.4), in the form chosen for phase 3
# (docs/DECISIONS.md D-033): on a dataset, so the result can be compared
# byte for byte with a clean run, which is stricter than reconciliation.
#
#   1. Write a seeded dataset to fresh topics.
#   2. Run A: one worker, no faults.
#   3. Run Z: WORKERS workers (3). ZOMBIE_AT_S seconds in, worker 0 is frozen
#      with SIGSTOP (the native-process form of `docker pause`) for
#      ZOMBIE_FOR_S seconds, then resumed. Its partitions are reassigned
#      after the session timeout and claimed with higher generations, so on
#      resuming it must log FENCED and exit 5. It is not restarted.
#   4. Output and Redis spend of A and Z are identical; no nondeterminism.
#
# Knobs (env): IMPRESSIONS, SEED, WORKERS, ZOMBIE_AT_S, ZOMBIE_FOR_S,
# TIMEOUT_S, BATCH_N, BATCH_T, CHECKPOINT_K, CLICK_WINDOW_MS.
set -euo pipefail
source "$(dirname "$0")/lib.sh"

IMPRESSIONS="${IMPRESSIONS:-2000000}"
SEED="${SEED:-7}"
WORKERS="${WORKERS:-3}"
ZOMBIE_AT_S="${ZOMBIE_AT_S:-8}"
ZOMBIE_FOR_S="${ZOMBIE_FOR_S:-30}"
KILL_MIN_S=1 KILL_MAX_S=1 # unused: no kills in this scenario
STAMP="$(date +%s)"
RUN_A="zombie-a-$STAMP"
RUN_Z="zombie-z-$STAMP"
WORK="$(mktemp -d "${TMPDIR:-/tmp}/zombie.XXXXXX")"
log "work dir: $WORK"
trap stop_workers EXIT

[[ -x "$WORKER" ]] || die "worker not built: $WORKER (make cpp-build)"
write_dataset "$SEED" "$IMPRESSIONS" "$WORK"

log "run A ($RUN_A): 1 worker, no faults"
supervise "$RUN_A" "$WORK" a 1 "" 0

# The partitions of the worker's latest assignment (a revoke drops them all).
owned_now() {
  awk '/ revoked p/ { delete own } / assigned p/ { own[$4] = 1 }
       END { for (p in own) printf " %s", p }' "$1"
}

ZOMBIE_STATE=running # running -> frozen -> resumed
zombie_hook() {
  local elapsed="$1" pid="${SUP_PIDS[0]}"
  if [[ $ZOMBIE_STATE == running && $elapsed -ge $ZOMBIE_AT_S ]]; then
    [[ -n "$pid" ]] || die "worker 0 died before it could be frozen"
    grep -q "assigned p" "$WORK/z.0.log" || die "worker 0 owned nothing when frozen"
    kill -STOP "$pid"
    ZOMBIE_STATE=frozen
    log "froze worker 0 (pid $pid) at ${elapsed}s, owning:$(owned_now "$WORK/z.0.log")"
  elif [[ $ZOMBIE_STATE == frozen && $elapsed -ge $((ZOMBIE_AT_S + ZOMBIE_FOR_S)) ]]; then
    kill -CONT "$pid"
    ZOMBIE_STATE=resumed
    log "resumed worker 0 at ${elapsed}s"
  fi
}
# The run is over only once the zombie has been resumed and has exited.
zombie_gone() { [[ $ZOMBIE_STATE == resumed && -z "${SUP_PIDS[0]}" ]]; }

log "run Z ($RUN_Z): $WORKERS workers; worker 0 frozen at ${ZOMBIE_AT_S}s for ${ZOMBIE_FOR_S}s"
SUP_HOOK=zombie_hook SUP_READY=zombie_gone SUP_NO_RESTART=0 \
  supervise "$RUN_Z" "$WORK" z "$WORKERS" "" 0

Z0="$WORK/z.0.log"
grep -q "FENCED" "$Z0" || die "the zombie never logged FENCED (see $Z0)"
grep -q "=== exited rc=$EXIT_FENCED ===" "$Z0" || die "the zombie did not exit $EXIT_FENCED (see $Z0)"
log "zombie: $(grep -m1 'FENCED' "$Z0" | cut -c25-)"
log "zombie: $(grep -c 'FENCED' "$Z0") FENCED lines, exit $EXIT_FENCED"
for ((i = 1; i < WORKERS; i++)); do
  ! grep -q "=== exited" "$WORK/z.$i.log" || die "worker $i exited (see $WORK/z.$i.log)"
done

check_clean "$WORK"/a.*.log "$WORK"/z.*.log
diff_runs "$RUN_A" "$RUN_Z"
build_tools "$WORK/bin"
reconcile_clean "$WORK/bin" "$RUN_Z" "$WORK/reconcile.txt"
log "PASS zombie: worker 0 fenced and exited; outputs and spend identical, reconciliation clean (logs: $WORK)"
