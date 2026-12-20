# Runs on the app instance, after tests/perf/prom.sh (tests/aws/measure.sh
# ships both). One measurement at RATE impressions/s, as tests/perf/sweep.sh
# does locally: warm up, a MEASURE_S window, then kill -9 of worker-3 and the
# time until every partition is caught up again. Prints one CSV row.
set -euo pipefail
: "${RATE:?}" "${PARTS:?}" "${INFRA_IP:?}" "${RUN_ID:?}"
WARM_S="${WARM_S:-120}"
MEASURE_S="${MEASURE_S:-60}"
RECOVER_S="${RECOVER_S:-180}"
CAUGHT_UP_MS="${CAUGHT_UP_MS:-7000}" # L + 2 s
WORKERS=(worker-1 worker-2 worker-3)
W=/tmp/sc-measure
mkdir -p "$W"
command -v jq >/dev/null || dnf install -y -q jq >&2

dash() { curl -sf localhost:8080/api/state | jq -r "$1"; }
ip_of() { docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$1"; }
scrape() { local c; for c in "${WORKERS[@]}"; do curl -sf "http://$(ip_of "$c"):9101/metrics" || true; done; }
now_ms() { date +%s%3N; }
cpu_seconds() { # workers' user + system CPU time, all threads, in clock ticks
  local c pid hz
  hz=$(getconf CLK_TCK)
  for c in "${WORKERS[@]}"; do # the container's init process is the worker
    pid=$(docker inspect -f '{{.State.Pid}}' "$c")
    awk '{ print $14 + $15 }' "/proc/$pid/stat"
  done | awk -v hz="$hz" '{ s += $1 } END { printf "%.2f\n", s / hz }'
}
recovered() {
  [[ $(dash "[(.partitions // [])[] | select(.state == \"RUNNING\" and .imp_lag_ms >= 0 and
    .imp_lag_ms <= $CAUGHT_UP_MS and .click_lag_ms >= 0 and .click_lag_ms <= $CAUGHT_UP_MS)] | length") \
    == "$PARTS" ]]
}
wait_recovered() { # wait_recovered SECONDS
  local deadline=$((SECONDS + $1))
  until recovered; do ((SECONDS < deadline)) || return 1; sleep 1; done
}

# Budgets that never bind (tests/perf/campaigns.yaml, shipped as CAMPAIGNS).
printf '%s\n' "$CAMPAIGNS" >/etc/streamcombiner/perf-campaigns.yaml
docker rm -f generator >/dev/null
docker run -d --name generator --network sc --restart unless-stopped -p 8081:8081 \
  -v /etc/streamcombiner/perf-campaigns.yaml:/etc/streamcombiner/perf-campaigns.yaml:ro \
  streamcombiner-go generator --mode live --brokers "$INFRA_IP:9092" --redis "$INFRA_IP:6379" \
  --run-id "$RUN_ID" --http :8081 --campaigns /etc/streamcombiner/perf-campaigns.yaml \
  --impressions-per-sec "$RATE" --partitions "$PARTS" >/dev/null
[[ ${MEASURE:-1} == 1 ]] || exit 0

wait_recovered 300 || { echo "rate $RATE: never caught up" >&2; exit 1; }
sleep "$WARM_S"
scrape >"$W/m0"; cpu0=$(cpu_seconds); t0=$(now_ms)
sleep "$MEASURE_S"
scrape >"$W/m1"; cpu1=$(cpu_seconds); t1=$(now_ms)

events=$(($(counter input_records_total <"$W/m1") - $(counter input_records_total <"$W/m0")))
eps=$(awk -v e="$events" -v ms="$((t1 - t0))" 'BEGIN { printf "%.0f", e * 1000 / ms }')
per_core=$(awk -v e="$events" -v c0="$cpu0" -v c1="$cpu1" 'BEGIN { printf "%.0f", e / (c1 - c0) }')
cores=$(awk -v c0="$cpu0" -v c1="$cpu1" -v ms="$((t1 - t0))" 'BEGIN { printf "%.2f", (c1 - c0) * 1000 / ms }')
for h in e2e_latency_ms batch_write_ms; do
  buckets "$h" <"$W/m0" >"$W/$h.0"
  buckets "$h" <"$W/m1" >"$W/$h.1"
done
p50=$(quantile 0.50 "$W/e2e_latency_ms.0" "$W/e2e_latency_ms.1")
p99=$(quantile 0.99 "$W/e2e_latency_ms.0" "$W/e2e_latency_ms.1")
w50=$(quantile 0.50 "$W/batch_write_ms.0" "$W/batch_write_ms.1")
w99=$(quantile 0.99 "$W/batch_write_ms.0" "$W/batch_write_ms.1")
lag=$(dash '[(.partitions // [])[] | .imp_lag_ms, .click_lag_ms] | max')
stored=$(dash '[(.partitions // [])[] | .impressions_stored] | add')

# The dashboard names owners and workers by container.
victim=worker-3
docker kill --signal KILL worker-3 >/dev/null
k0=$(now_ms)
deadline=$((SECONDS + RECOVER_S))
until [[ $(dash "[(.partitions // [])[] | select(.owner == \"$victim\")] | length") == 0 ]] && recovered; do
  ((SECONDS < deadline)) || break
  sleep 0.5
done
if recovered; then rec_ms=$(($(now_ms) - k0)); else rec_ms=timeout; fi
rec_metric=$(dash "[(.workers // [])[] | select(.name != \"$victim\") |
  .counters.last_recovery_ms // 0] | max")
docker start worker-3 >/dev/null
wait_recovered 300 || echo "rate $RATE: not caught up after restarting worker-3" >&2

ok=yes
((eps * 100 >= RATE * 95)) || ok=no # counts heartbeats and clicks too, so ~1.04x RATE when healthy
[[ $rec_ms != timeout ]] || ok=no
echo "$RATE,$eps,$per_core,$cores,$p50,$p99,$w50,$w99,$lag,$stored,$rec_ms,$rec_metric,$ok"
