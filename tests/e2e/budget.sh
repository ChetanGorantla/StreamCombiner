#!/usr/bin/env bash
# budget: "budgets stop campaigns" (HANDOFF.md 11 phase 3, 7.3).
#
# One worker and the generator in live mode. Campaign 4 gets a small daily
# budget. The scenario passes when:
#   1. the ad server excludes campaign 4 once its Redis spend reaches the
#      budget, and no campaign-4 impression is generated for HOLD_S seconds
#      while the other campaign keeps being served;
#   2. raising campaign 4's budget in Redis brings it back.
#
# Knobs (env): RATE, BUDGET_MICROS, HOLD_S, TIMEOUT_S.
set -euo pipefail
source "$(dirname "$0")/lib.sh"

RATE="${RATE:-2000}"
BUDGET_MICROS="${BUDGET_MICROS:-20000000}" # 400 campaign-4 clicks
HOLD_S="${HOLD_S:-10}"
TIMEOUT_S="${TIMEOUT_S:-180}"
GEN_HTTP="127.0.0.1:${GEN_PORT:-18081}"
RUN="budget-$(date +%s)"
WORK="$(mktemp -d "${TMPDIR:-/tmp}/budget.XXXXXX")"
log "work dir: $WORK"

[[ -x "$WORKER" ]] || die "worker not built: $WORKER (make cpp-build)"
WORKER_PID="" GEN_PID=""
cleanup() {
  [[ -z "$GEN_PID" ]] || kill -TERM "$GEN_PID" 2>/dev/null || true
  [[ -z "$WORKER_PID" ]] || kill -TERM "$WORKER_PID" 2>/dev/null || true
  wait 2>/dev/null || true
}
trap cleanup EXIT

redis_cli() { "${COMPOSE[@]}" exec -T redis redis-cli "$@"; }
stats() { curl -sf "http://$GEN_HTTP/stats"; }
# field EXPR: evaluate a Python expression over the generator's stats `s`.
field() { stats | python3 -c "import json,sys; s=json.load(sys.stdin); print($1)"; }
excluded4() { [[ $(field "4 in (s['excluded'] or [])") == True ]]; }
included4() { ! excluded4; }
api_up() { stats >/dev/null; }
served() { field "s['impressions_by_campaign'].get('$1', 0)"; }
wait_for() { # wait_for SECONDS DESCRIPTION COMMAND...
  local deadline=$((SECONDS + $1)) what="$2"
  shift 2
  until "$@"; do
    ((SECONDS < deadline)) || die "timed out waiting for $what"
    sleep 1
  done
}

cat >"$WORK/campaigns.yaml" <<YAML
campaigns:
  - {id: 1, cpc_micros: 250000, daily_budget_micros: 1000000000000, weight: 4}
  - {id: 4, cpc_micros: 50000, daily_budget_micros: $BUDGET_MICROS, weight: 2}
YAML

reset_topics
(cd "$ROOT" && go build -o "$WORK/generator" ./generator)
write_worker_config "$WORK/worker.json" "$RUN"
"$WORKER" --config "$WORK/worker.json" >"$WORK/worker.log" 2>&1 &
WORKER_PID=$!
"$WORK/generator" --mode live --brokers "$BROKERS" --redis "$REDIS_ADDR" --run-id "$RUN" \
  --http "$GEN_HTTP" --campaigns "$WORK/campaigns.yaml" --impressions-per-sec "$RATE" \
  --ctr 0.05 --click-delay-mean-ms 2000 --click-window-ms "${CLICK_WINDOW_MS:-600000}" \
  >"$WORK/generator.log" 2>&1 &
GEN_PID=$!
wait_for 30 "the generator API" api_up
log "live traffic: $RATE impressions/s, campaign 4 budget $BUDGET_MICROS micros"

wait_for "$TIMEOUT_S" "campaign 4 to be excluded" excluded4
day=$(date -u +%Y-%m-%d)
spend4=$(redis_cli HGET "$RUN:spend:$day" 4 | tr -d '\r')
log "campaign 4 excluded: spend $spend4 >= budget $BUDGET_MICROS"
((spend4 >= BUDGET_MICROS)) || die "excluded below budget"

c4=$(served 4)
c1=$(served 1)
sleep "$HOLD_S"
c4b=$(served 4)
c1b=$(served 1)
log "over ${HOLD_S}s: campaign 4 impressions $c4 -> $c4b, campaign 1 $c1 -> $c1b"
((c4b == c4)) || die "campaign 4 was still served after exclusion"
((c1b > c1)) || die "campaign 1 stopped being served"

redis_cli HSET "$RUN:budget" 4 1000000000000 >/dev/null
wait_for 10 "campaign 4 to be served again" included4
sleep 2
(($(served 4) > c4b)) || die "campaign 4 not served after its budget was raised"
log "budget raised: campaign 4 served again ($(served 4) impressions)"

! grep -q "nondeterminism_detected key=\|partition_failed\|FENCED" "$WORK/worker.log" ||
  die "worker problems (see $WORK/worker.log)"
log "PASS budget: campaign 4 stopped at its budget and resumed when raised (logs: $WORK)"
