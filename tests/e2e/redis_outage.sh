#!/usr/bin/env bash
# redis_outage (HANDOFF.md 10.3): Redis is frozen (`docker pause`) for
# OUTAGE_S seconds during live traffic. Passes when output keeps flowing
# during the outage and, after recovery, either spend matches (the queued
# updates were applied) or redis_spend_gap > 0, reconciliation reports the
# drift, and rebuild-spend (run while traffic continues) makes it clean.
#
# By default the workers' queue is small (REDIS_CAP per partition) so the
# outage overflows it and the rebuild path is exercised; REDIS_CAP=10000
# (the default config) rides out the outage without a gap.
#
# Knobs (env): WORKERS, RATE, OUTAGE_S, REDIS_CAP, LAG_OK_MS.
set -euo pipefail
source "$(dirname "$0")/lib.sh"

WORKERS="${WORKERS:-2}"
RATE="${RATE:-2000}"
OUTAGE_S="${OUTAGE_S:-60}"
REDIS_CAP="${REDIS_CAP:-10}"
RUN="redisout-$(date +%s)"
WORK="$(mktemp -d "${TMPDIR:-/tmp}/redisout.XXXXXX")"
log "work dir: $WORK"
trap live_cleanup EXIT

[[ -x "$WORKER" ]] || die "worker not built: $WORKER (make cpp-build)"
build_tools "$WORK/bin"
reset_topics
start_generator "$WORK/bin" "$RUN" "$WORK/generator.log" --impressions-per-sec "$RATE" \
  --ctr 0.05 --click-delay-mean-ms 2000
start_workers "$RUN" "$WORK" "$WORKERS" ". + {redis_pending_cap: $REDIS_CAP}"
start_dashboard "$WORK/bin" "$RUN" "$WORKERS" "$WORK/dashboard.log"
wait_for 120 "every partition to be current" caught_up
log "all partitions current"

infra_pause redis
log "Redis frozen for ${OUTAGE_S}s"
done0=$(batches_done "$WORK")
sleep "$OUTAGE_S"
done1=$(batches_done "$WORK")
log "during the outage: batches completed $done0 -> $done1"
((done1 > done0 + OUTAGE_S)) || die "output stopped while Redis was down"
infra_unpause redis
log "Redis resumed"
wait_for 120 "every partition to be current" caught_up
sleep 10 # queued updates drain, later batches are applied

gap=$(dash '.totals.redis_spend_gap // 0')
workers_alive || die "a worker exited (see $WORK/w.*.log)"
check_clean "$WORK"/w.*.log
if ((gap == 0)); then
  log "no update was dropped"
  reconcile_clean "$WORK/bin" "$RUN" "$WORK/reconcile.txt"
else
  log "redis_spend_gap=$gap: updates were dropped"
  if reconcile_run "$WORK/bin" "$RUN" "$WORK/reconcile-before.txt"; then
    die "reconciliation missed the dropped updates (see $WORK/reconcile-before.txt)"
  fi
  grep -q "spend_drift_micros=[1-9]" "$WORK/reconcile-before.txt" ||
    { cat "$WORK/reconcile-before.txt" >&2; die "expected spend drift, got another failure"; }
  log "reconcile before repair: $(grep -o 'spend_drift_micros=[0-9]*' "$WORK/reconcile-before.txt")"
  days=$(sed -n 's/.*spend_days=\[\([^]]*\)\].*/\1/p' "$WORK/reconcile-before.txt" | tr ' ' ',')
  "$WORK/bin/rebuild-spend" --endpoint "$S3_ENDPOINT" --redis "$REDIS_ADDR" --run-id "$RUN" \
    --day "$days" --partitions "$NUM_PARTITIONS" >"$WORK/rebuild.txt" 2>&1 ||
    { cat "$WORK/rebuild.txt" >&2; die "rebuild-spend failed"; }
  log "$(tail -1 "$WORK/rebuild.txt")"
  sleep 5 # traffic continues on top of the rebuilt hashes
  reconcile_clean "$WORK/bin" "$RUN" "$WORK/reconcile.txt"
fi
log "PASS redis_outage (logs: $WORK)"
