#!/usr/bin/env bash
# Live load test and SLO sweep (HANDOFF.md 10.4, DESIGN.md 3).
#
# For each (N, T, K): fresh topics and LocalStack, WORKERS workers with that
# batching and checkpoint interval, the live generator at RATE impressions/s
# (plus its clicks and heartbeats), and the dashboard as the status reader.
# After warm-up, a MEASURE_S window gives events/s, events per CPU-second
# of the workers, and e2e latency quantiles (from the workers' e2e_latency_ms
# histograms, interpolated within a bucket). Then one worker gets kill -9 and
# the time until every partition is caught up again is recovery. Appends one
# CSV row per configuration to OUT.
#
#   tests/perf/sweep.sh                     # the full 27-point grid
#   NS=5000 TS=2000 KS=15 tests/perf/sweep.sh   # one point
#
# Needs `make up`, a built worker (build/ci) and Go tools. On macOS the run
# holds an idle-sleep assertion (caffeinate -i) for its lifetime: a sleeping
# host pauses the Colima VM and stalls Kafka mid-measurement. It stops if
# the battery is discharging below MIN_BATTERY percent. Points already in
# OUT are skipped, so a stopped sweep resumes.
set -euo pipefail
if command -v caffeinate >/dev/null && [[ -z "${SC_CAFFEINATED:-}" ]]; then
  SC_CAFFEINATED=1 exec caffeinate -i "$0" "$@"
fi
source "$(dirname "$0")/../e2e/lib.sh"

RATE="${RATE:-48000}"
WORKERS="${WORKERS:-3}"
export CLICK_WINDOW_MS="${CLICK_WINDOW_MS:-120000}"
WARM_S="${WARM_S:-100}"
MEASURE_S="${MEASURE_S:-45}"
MIN_BATTERY="${MIN_BATTERY:-25}"
RECOVER_S="${RECOVER_S:-180}"
NS="${NS:-1000 5000 20000}"
TS="${TS:-500 2000 5000}"
KS="${KS:-5 15 45}"
OUT="${OUT:-$ROOT/docs/results/sweep.csv}"
WORK="${WORK:-$(mktemp -d -t sc-perf)}"
# Caught up: both watermarks within 2 s of the head (HANDOFF.md 5.7
# recovery_ms), i.e. lag <= L + 2 s.
CAUGHT_UP_MS="${CAUGHT_UP_MS:-7000}"
BIN="$WORK/bin"

trap live_cleanup EXIT

# Sums of every worker's /metrics, for slots "$@".
scrape() {
  local s
  for s in "$@"; do curl -sf "http://127.0.0.1:$((METRICS_PORT_BASE + s))/metrics" || true; done
}

# counter NAME < metrics: summed over every label set.
counter() {
  awk -v n="$1" 'index($1, n) == 1 && ($1 == n || substr($1, length(n) + 1, 1) == "{") { s += $2 }
    END { printf "%.0f\n", s }'
}

# buckets NAME < metrics: "le count" lines, summed over workers.
buckets() {
  awk -v n="$1_bucket{" 'index($1, n) == 1 && match($1, /le="[^"]*"/) {
      c[substr($1, RSTART + 4, RLENGTH - 5)] += $2 }
    END { for (k in c) print (k == "+Inf" ? 1e18 : k), c[k] }' | sort -g
}

# quantile Q BEFORE AFTER: from two bucket snapshots, the Q quantile of the
# observations between them, interpolated linearly within its bucket.
quantile() {
  join <(sort -k1,1 "$2") <(sort -k1,1 "$3") | awk '{ print $1, $3 - $2 }' | sort -g |
    awk -v q="$1" '{ le[NR] = $1; c[NR] = $2 }
      END {
        total = c[NR]
        if (total <= 0) { print "nan"; exit }
        t = q * total; prev = 0; lo = 0
        for (i = 1; i <= NR; i++) {
          if (c[i] >= t) {
            if (le[i] == 1e18) { print ">" lo; exit }
            printf "%.0f\n", lo + (le[i] - lo) * (t - prev) / (c[i] - prev); exit
          }
          prev = c[i]; lo = le[i]
        }
      }'
}

# CPU seconds used so far by the processes "$@".
cpu_seconds() {
  ps -o time= -p "$(IFS=,; echo "$*")" |
    awk -F: '{ s += (NF == 3) ? $1 * 3600 + $2 * 60 + $3 : $1 * 60 + $2 } END { printf "%.2f\n", s }'
}

now_ms() { python3 -c 'import time; print(int(time.time() * 1000))'; }

# Every partition RUNNING on a live worker with both lags in [0, CAUGHT_UP_MS].
recovered() {
  [[ $(dash "[(.partitions // [])[] | select(.state == \"RUNNING\" and .imp_lag_ms >= 0 and
    .imp_lag_ms <= $CAUGHT_UP_MS and .click_lag_ms >= 0 and .click_lag_ms <= $CAUGHT_UP_MS)] | length") \
    == "$NUM_PARTITIONS" ]]
}

fresh_infra() {
  reset_topics
  # LocalStack is in-memory but keeps large objects in unlinked temp files
  # until it restarts (docs/PROGRESS.md, phase 4); its ready hook recreates
  # the bucket and table.
  "${COMPOSE[@]}" restart localstack >/dev/null
  "${COMPOSE[@]}" up -d --wait localstack >/dev/null
}

# Fails when running on a battery below MIN_BATTERY percent.
battery_ok() {
  command -v pmset >/dev/null || return 0
  pmset -g batt | grep -q "discharging" || return 0
  local pct
  pct=$(pmset -g batt | grep -oE '[0-9]+%' | head -1 | tr -d %)
  ((pct >= MIN_BATTERY))
}

run_config() {
  local n="$1" t="$2" k="$3"
  if [[ -s "$OUT" ]] && grep -q "^$n,$t,$k," "$OUT"; then
    log "n$n-t$t-k$k: already in $OUT"
    return
  fi
  battery_ok || die "battery below ${MIN_BATTERY}% and discharging; stopping (rerun to resume)"
  local name="n$n-t$t-k$k" run="perf-n$n-t$t-k$k-$(date +%s)"
  local dir="$WORK/$name" slots=() i
  mkdir -p "$dir"
  for ((i = 0; i < WORKERS; i++)); do slots+=("$i"); done
  log "$name: fresh topics and LocalStack"
  fresh_infra
  BG_PIDS=()
  start_workers "$run" "$dir" "$WORKERS" \
    ".core += {batch_max_records: $n, batch_max_event_span_ms: $t, checkpoint_every_batches: $k}"
  start_generator "$BIN" "$run" "$dir/gen.log" --impressions-per-sec "$RATE" \
    --campaigns "$ROOT/tests/perf/campaigns.yaml"
  start_dashboard "$BIN" "$run" "$WORKERS" "$dir/dash.log"
  wait_for 180 "every partition to catch up" caught_up
  log "$name: warm-up ${WARM_S}s"
  sleep "$WARM_S"
  workers_alive || die "$name: a worker died during warm-up"

  scrape "${slots[@]}" >"$dir/m0"
  local cpu0 t0 cpu1 t1
  cpu0=$(cpu_seconds "${SUP_PIDS[@]}")
  t0=$(now_ms)
  sleep "$MEASURE_S"
  scrape "${slots[@]}" >"$dir/m1"
  cpu1=$(cpu_seconds "${SUP_PIDS[@]}")
  t1=$(now_ms)
  workers_alive || die "$name: a worker died during the window"

  local events eps per_core p50 p99 lag stored
  events=$(($(counter input_records_total <"$dir/m1") - $(counter input_records_total <"$dir/m0")))
  eps=$(awk -v e="$events" -v ms="$((t1 - t0))" 'BEGIN { printf "%.0f", e * 1000 / ms }')
  per_core=$(awk -v e="$events" -v c0="$cpu0" -v c1="$cpu1" 'BEGIN { printf "%.0f", e / (c1 - c0) }')
  buckets e2e_latency_ms <"$dir/m0" >"$dir/lat0"
  buckets e2e_latency_ms <"$dir/m1" >"$dir/lat1"
  p50=$(quantile 0.50 "$dir/lat0" "$dir/lat1")
  p99=$(quantile 0.99 "$dir/lat0" "$dir/lat1")
  lag=$(dash '[(.partitions // [])[] | .imp_lag_ms, .click_lag_ms] | max')
  stored=$(dash '[(.partitions // [])[] | .impressions_stored] | add')
  log "$name: ${eps} events/s, ${per_core} events/CPU-s, p50 ${p50} ms, p99 ${p99} ms, max lag ${lag} ms, ${stored} stored"

  # Crash one worker; the others take its partitions (and, with eager
  # rebalancing, restore all of theirs too).
  local victim=$((WORKERS - 1)) k0 rec_ms rec_metric
  kill -KILL "${SUP_PIDS[$victim]}"
  k0=$(now_ms)
  local deadline=$((SECONDS + RECOVER_S))
  # Wait for the group to notice (the victim's partitions move), then for
  # every partition to be caught up.
  until [[ $(dash "[(.partitions // [])[] | select(.owner == \"w$victim\")] | length") == 0 ]] && recovered; do
    ((SECONDS < deadline)) || break
    sleep 0.5
  done
  if recovered; then rec_ms=$(($(now_ms) - k0)); else rec_ms="timeout"; fi
  rec_metric=$(dash "[(.workers // [])[] | select(.worker_id != \"w$victim\") | .counters.last_recovery_ms // 0] | max")
  log "$name: recovered in ${rec_ms} ms after kill -9 (worker recovery_ms ${rec_metric})"

  # A window that fell short of the offered rate (a stalled host or broker)
  # is not a valid measurement of this configuration.
  local ok=yes
  ((eps * 100 >= RATE * 95)) || ok=no
  [[ $rec_ms != timeout ]] || ok=no
  [[ -s "$OUT" ]] || echo "n,t_ms,k,rate,events_per_s,events_per_cpu_s,p50_ms,p99_ms,max_lag_ms,stored,recovery_ms,worker_recovery_ms,ok" >"$OUT"
  echo "$n,$t,$k,$RATE,$eps,$per_core,$p50,$p99,$lag,$stored,$rec_ms,$rec_metric,$ok" >>"$OUT"
  live_cleanup
  SUP_PIDS=()
  BG_PIDS=()
}

mkdir -p "$(dirname "$OUT")" "$BIN"
build_tools "$BIN"
log "work dir $WORK; results to $OUT"
for n in $NS; do
  for t in $TS; do
    for k in $KS; do run_config "$n" "$t" "$k"; done
  done
done
log "sweep done"
