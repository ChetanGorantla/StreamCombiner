#!/usr/bin/env bash
# s3_outage (HANDOFF.md 10.3): LocalStack is frozen (`docker pause`) for
# OUTAGE_S seconds during live traffic. LocalStack serves both S3 and
# DynamoDB here, so the checkpoint store is down too (docs/DECISIONS.md
# D-040). Passes when, during the outage, no batch completes (no output
# file confirmed, so no checkpoint is written) and consumer lag rises, and
# after recovery the backlog drains, every partition is current again,
# nothing failed, and reconciliation is clean.
#
# Knobs (env): WORKERS, RATE, OUTAGE_S, LAG_OK_MS.
set -euo pipefail
source "$(dirname "$0")/lib.sh"

WORKERS="${WORKERS:-2}"
RATE="${RATE:-2000}"
OUTAGE_S="${OUTAGE_S:-60}"
RUN="s3out-$(date +%s)"
WORK="$(mktemp -d "${TMPDIR:-/tmp}/s3out.XXXXXX")"
log "work dir: $WORK"
trap live_cleanup EXIT

# Consumer lag: Kafka high watermarks minus the workers' next offsets, both
# topics, all partitions (offsets read first, so the result is not negative).
consumer_lag() {
  local hwm next
  next=$(dash '[.partitions[] | .next_imp_offset + .next_click_offset] | add')
  hwm=$( (high_watermarks impressions; high_watermarks clicks) | awk '{s += $2} END {print s}')
  echo $((hwm - next))
}

[[ -x "$WORKER" ]] || die "worker not built: $WORKER (make cpp-build)"
build_tools "$WORK/bin"
reset_topics
start_generator "$WORK/bin" "$RUN" "$WORK/generator.log" --impressions-per-sec "$RATE" \
  --ctr 0.05 --click-delay-mean-ms 2000
start_workers "$RUN" "$WORK" "$WORKERS"
start_dashboard "$WORK/bin" "$RUN" "$WORKERS" "$WORK/dashboard.log"
wait_for 120 "every partition to be current" caught_up
wait_for 60 "a first checkpoint" grep -q "ckpt=1" "$WORK"/w.0.log
lag0=$(consumer_lag)
log "all partitions current; consumer lag $lag0"

infra_pause localstack
log "LocalStack frozen for ${OUTAGE_S}s"
sleep 5 # writes already past their S3 calls finish
done0=$(batches_done "$WORK")
sleep $((OUTAGE_S - 5))
done1=$(batches_done "$WORK")
lag1=$(consumer_lag)
log "during the outage: batches completed $done0 -> $done1; consumer lag $lag0 -> $lag1"
((done1 == done0)) || die "batches completed while S3 was down"
((lag1 > lag0 + RATE * OUTAGE_S / 4)) || die "consumer lag did not rise"
workers_alive || die "a worker exited during the outage (see $WORK/w.*.log)"

infra_unpause localstack
log "LocalStack resumed"
wait_for 300 "the backlog to drain" caught_up
done2=$(batches_done "$WORK")
log "backlog drained: consumer lag $(consumer_lag); batches completed $done1 -> $done2"
((done2 > done1)) || die "no batch completed after recovery"
workers_alive || die "a worker exited (see $WORK/w.*.log)"
check_clean "$WORK"/w.*.log
reconcile_clean "$WORK/bin" "$RUN" "$WORK/reconcile.txt"
log "PASS s3_outage (logs: $WORK)"
