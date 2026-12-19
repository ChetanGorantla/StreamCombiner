#!/usr/bin/env bash
# stuck_partition (HANDOFF.md 10.3): the generator stops sending to
# impressions p3 (pause_partition, a stuck producer). Passes when only
# shard 3's watermark stalls while the other partitions stay current and
# the billable latency p99 stays near its baseline, p3 catches up after the
# producer resumes, and reconciliation is clean.
#
# Knobs (env): WORKERS, RATE, STUCK_S, LAG_OK_MS, TIMEOUT_S.
set -euo pipefail
source "$(dirname "$0")/lib.sh"

WORKERS="${WORKERS:-2}"
RATE="${RATE:-2000}"
STUCK_S="${STUCK_S:-40}"
STUCK_P=3
RUN="stuck-$(date +%s)"
WORK="$(mktemp -d "${TMPDIR:-/tmp}/stuck.XXXXXX")"
log "work dir: $WORK"
trap live_cleanup EXIT

[[ -x "$WORKER" ]] || die "worker not built: $WORKER (make cpp-build)"
build_tools "$WORK/bin"
reset_topics
start_generator "$WORK/bin" "$RUN" "$WORK/generator.log" --impressions-per-sec "$RATE" \
  --ctr 0.05 --click-delay-mean-ms 2000
start_workers "$RUN" "$WORK" "$WORKERS"
start_dashboard "$WORK/bin" "$RUN" "$WORKERS" "$WORK/dashboard.log"
wait_for 120 "every partition to be current" caught_up
sleep 10 # a baseline of billable latency
base_p99=$(dash .p99_latency_ms)
log "all partitions current; billable p99 ${base_p99} ms"

knobs "{\"pause_partition\":{\"topic\":\"impressions\",\"partition\":$STUCK_P}}"
log "impressions p$STUCK_P paused for ${STUCK_S}s"
worst_other=0
for ((t = 0; t < STUCK_S; t++)); do
  sleep 1
  other=$(dash "[.partitions[] | select(.partition != $STUCK_P) | .imp_lag_ms, .click_lag_ms] | max")
  ((other > worst_other)) && worst_other=$other
done
stuck_lag=$(dash ".partitions[] | select(.partition == $STUCK_P) | [.imp_lag_ms, .click_lag_ms] | min")
stuck_p99=$(dash .p99_latency_ms)
log "after ${STUCK_S}s: p$STUCK_P lag ${stuck_lag} ms; worst lag elsewhere ${worst_other} ms; p99 ${stuck_p99} ms"
((stuck_lag >= (STUCK_S - 10) * 1000)) || die "p$STUCK_P's watermarks did not stall"
((worst_other <= LAG_OK_MS)) || die "another partition fell behind (${worst_other} ms)"
awk -v b="$base_p99" -v s="$stuck_p99" 'BEGIN { exit !(s <= b * 1.5 + 2000) }' ||
  die "billable p99 rose from $base_p99 to $stuck_p99 ms"

knobs '{"pause_partition":null}'
wait_for 120 "p$STUCK_P to catch up" caught_up
log "p$STUCK_P resumed and caught up"
workers_alive || die "a worker exited (see $WORK/w.*.log)"
check_clean "$WORK"/w.*.log
reconcile_clean "$WORK/bin" "$RUN" "$WORK/reconcile.txt"
log "PASS stuck_partition (logs: $WORK)"
