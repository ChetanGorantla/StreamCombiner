#!/usr/bin/env bash
# retention_gap (HANDOFF.md 10.3): a partition's checkpoint points below the
# log start. One worker runs live traffic until p3 has a checkpoint, then is
# killed; the records of impressions p3 are deleted up to the current high
# watermark (kafka-delete-records: what retention does, sooner); the worker
# restarts. Passes when p3 goes FAILED with an alert (the partition_failed
# log line and the dashboard's FAILED state and event), the process keeps
# running, the other partitions stay current, and reconciliation of what was
# written is clean.
#
# Knobs (env): RATE, AFTER_S, LAG_OK_MS.
set -euo pipefail
source "$(dirname "$0")/lib.sh"

RATE="${RATE:-2000}"
AFTER_S="${AFTER_S:-20}"
GAP_P=3
RUN="retention-$(date +%s)"
WORK="$(mktemp -d "${TMPDIR:-/tmp}/retention.XXXXXX")"
log "work dir: $WORK"
trap live_cleanup EXIT

# Every partition but GAP_P RUNNING and current.
others_current() {
  [[ $(dash "[.partitions[] | select(.partition != $GAP_P and .state == \"RUNNING\" and
    .imp_lag_ms >= 0 and .imp_lag_ms <= $LAG_OK_MS and .click_lag_ms >= 0 and
    .click_lag_ms <= $LAG_OK_MS)] | length") == $((NUM_PARTITIONS - 1)) ]]
}
gap_failed() { [[ $(dash ".partitions[] | select(.partition == $GAP_P) | .state") == FAILED ]]; }

[[ -x "$WORKER" ]] || die "worker not built: $WORKER (make cpp-build)"
build_tools "$WORK/bin"
reset_topics
start_generator "$WORK/bin" "$RUN" "$WORK/generator.log" --impressions-per-sec "$RATE" \
  --ctr 0.05 --click-delay-mean-ms 2000
start_workers "$RUN" "$WORK" 1
start_dashboard "$WORK/bin" "$RUN" 1 "$WORK/dashboard.log"
wait_for 120 "every partition to be current" caught_up
wait_for 60 "a checkpoint of p$GAP_P" grep -q "batch_done p=$GAP_P .* ckpt=1" "$WORK/w.0.log"

kill -KILL "${SUP_PIDS[0]}"
wait "${SUP_PIDS[0]}" 2>/dev/null || true
echo "=== kill -9 ===" >>"$WORK/w.0.log"
ckpt=$(grep "batch_done p=$GAP_P .* ckpt=1" "$WORK/w.0.log" | tail -1 | sed 's/.*end_imp=\([0-9]*\).*/\1/')
sleep 2 # more impressions arrive past the checkpoint
hwm=$(high_watermarks impressions | awk -v p="$GAP_P" '$1 == p {print $2}')
((hwm > ckpt)) || die "no records past the checkpoint (hwm $hwm, checkpoint $ckpt)"
echo "{\"version\":1,\"partitions\":[{\"topic\":\"impressions\",\"partition\":$GAP_P,\"offset\":$hwm}]}" |
  "${COMPOSE[@]}" exec -T kafka sh -c 'cat >/tmp/delete-records.json'
"${COMPOSE[@]}" exec -T kafka /opt/kafka/bin/kafka-delete-records.sh --bootstrap-server localhost:9092 \
  --offset-json-file /tmp/delete-records.json >"$WORK/delete-records.txt" 2>&1 ||
  { cat "$WORK/delete-records.txt" >&2; die "kafka-delete-records failed"; }
log "worker killed; impressions p$GAP_P deleted below $hwm (its checkpoint resumes at $ckpt)"

start_worker 0 "$WORK/$RUN.json" "$WORK/w.0.log" ""
wait_for 120 "p$GAP_P to fail" gap_failed
grep -q "partition_failed p=$GAP_P reason=retention" "$WORK/w.0.log" ||
  die "no partition_failed alert for p$GAP_P in the log"
dash '.events[].text' | grep -q "p$GAP_P FAILED" || die "no FAILED event on the dashboard"
log "p$GAP_P FAILED: $(grep "partition_failed p=$GAP_P" "$WORK/w.0.log" | tail -1 | cut -c1-160)"

wait_for 120 "the other partitions to be current" others_current
done0=$(batches_done "$WORK")
sleep "$AFTER_S"
done1=$(batches_done "$WORK")
workers_alive || die "the worker exited (see $WORK/w.0.log)"
others_current || die "another partition fell behind"
gap_failed || die "p$GAP_P left the FAILED state"
((done1 > done0)) || die "no batch completed after the failure"
log "after ${AFTER_S}s the worker is still running: batches completed $done0 -> $done1"
! grep -q "nondeterminism_detected key=" "$WORK/w.0.log" || die "nondeterminism detected"
reconcile_clean "$WORK/bin" "$RUN" "$WORK/reconcile.txt"
log "PASS retention_gap (logs: $WORK)"
