#!/usr/bin/env bash
# future_ts (HANDOFF.md 10.3): the generator stamps a fraction of events one
# year ahead (future_ts_prob). Passes when no watermark jumps (every lag
# stays within [0, LAG_OK_MS] the whole time), the output's quarantined
# counts equal what the generator sent stamped ahead (in_quarantined =
# future impressions + future clicks; QUARANTINED_TIMESTAMP records =
# future clicks), and reconciliation is clean.
#
# Knobs (env): WORKERS, RATE, PROB, INJECT_S, SETTLE_S, LAG_OK_MS.
set -euo pipefail
source "$(dirname "$0")/lib.sh"

WORKERS="${WORKERS:-2}"
RATE="${RATE:-2000}"
PROB="${PROB:-0.001}"
INJECT_S="${INJECT_S:-40}"
SETTLE_S="${SETTLE_S:-15}"
RUN="future-$(date +%s)"
WORK="$(mktemp -d "${TMPDIR:-/tmp}/future.XXXXXX")"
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
log "all partitions current"

knobs "{\"future_ts_prob\":$PROB}"
log "future_ts_prob=$PROB for ${INJECT_S}s"
lo=999999999 hi=0
for ((t = 0; t < INJECT_S + SETTLE_S; t++)); do
  ((t == INJECT_S)) && knobs '{"future_ts_prob":0}'
  sleep 1
  read -r a b < <(dash '[.partitions[] | .imp_lag_ms, .click_lag_ms] | "\(min) \(max)"')
  ((a < lo)) && lo=$a
  ((b > hi)) && hi=$b
done
log "watermark lag over the run: min ${lo} ms, max ${hi} ms"
((lo >= 0)) || die "a watermark jumped ahead of the wall clock (lag ${lo} ms)"
((hi <= LAG_OK_MS)) || die "a watermark fell behind (lag ${hi} ms)"

fi_=$(gen_stats .future_impressions)
fc=$(gen_stats .future_clicks)
((fi_ + fc > 0)) || die "nothing was stamped ahead; raise PROB or INJECT_S"
workers_alive || die "a worker exited (see $WORK/w.*.log)"
check_clean "$WORK"/w.*.log
reconcile_clean "$WORK/bin" "$RUN" "$WORK/reconcile.txt"
in_q=$(sed -n 's/.* in_quarantined=\([0-9]*\).*/\1/p' "$WORK/reconcile.txt")
q=$(sed -n 's/.* quarantined=\([0-9]*\)$/\1/p' "$WORK/reconcile.txt")
log "sent ahead: $fi_ impressions + $fc clicks; output: in_quarantined=$in_q, QUARANTINED_TIMESTAMP=$q"
((in_q == fi_ + fc)) || die "in_quarantined $in_q != $((fi_ + fc)) sent ahead"
((q == fc)) || die "QUARANTINED_TIMESTAMP records $q != $fc clicks sent ahead"
log "PASS future_ts (logs: $WORK)"
