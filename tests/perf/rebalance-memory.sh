#!/usr/bin/env bash
# Worker memory across rebalances (D-052, D-053), on the Linux worker image
# (glibc, as on AWS): 3 worker containers at RATE impressions/s grow state
# for GROW_S, then CYCLES times worker 3 is killed (-9), left down DOWN_S,
# and started again, each a full eager rebalance both ways. After the growth
# and after every cycle it records each worker's resident memory (VmRSS) and
# the stored impressions; a build that holds on to freed memory shows bytes
# per stored impression climbing from cycle to cycle.
#
#   IMAGE=streamcombiner-worker WORKER_ENV="MALLOC_ARENA_MAX=2" \
#     tests/perf/rebalance-memory.sh
#
# Needs `make up` and the images (make aws-build, or docker compose build).
set -euo pipefail
source "$(dirname "$0")/../e2e/lib.sh"
source "$(dirname "$0")/prom.sh"

IMAGE="${IMAGE:-streamcombiner-worker}"
LABEL="${LABEL:-$IMAGE}"
WORKER_ENV="${WORKER_ENV:-}"
RATE="${RATE:-15000}"
GROW_S="${GROW_S:-240}"
CYCLES="${CYCLES:-4}"
DOWN_S="${DOWN_S:-30}"
UP_S="${UP_S:-60}"
OUT="${OUT:-/dev/stdout}"
NET=streamcombiner_default
RUN="mem-$(date +%s)"
# Under the repo: Colima shares only the home directory with containers.
WORK="$ROOT/build/rebalance-memory/$RUN"
NAMES=(memw-1 memw-2 memw-3)

cleanup() { docker rm -f "${NAMES[@]}" memgen >/dev/null 2>&1 || true; }
trap cleanup EXIT
cleanup
mkdir -p "$WORK"

log "$LABEL: fresh topics and LocalStack; run $RUN at $RATE/s"
reset_topics
"${COMPOSE[@]}" restart localstack >/dev/null
"${COMPOSE[@]}" up -d --wait localstack >/dev/null

cat >"$WORK/worker.json" <<EOF
{"run_id": "$RUN", "brokers": "kafka:19092", "redis_addr": "redis:6379",
 "s3_endpoint": "http://localstack:4566", "dynamodb_endpoint": "http://localstack:4566",
 "admin_addr": "0.0.0.0:9100", "metrics_addr": "0.0.0.0:9101"}
EOF
envs=(-e AWS_ACCESS_KEY_ID=test -e AWS_SECRET_ACCESS_KEY=test -e AWS_REGION=us-east-1
  -e AWS_EC2_METADATA_DISABLED=true)
for kv in $WORKER_ENV; do envs+=(-e "$kv"); done
for i in 0 1 2; do
  # The cap keeps a runaway build from taking Kafka and LocalStack down with
  # it: the kernel kills only that worker, and the run reports it.
  docker run -d --name "${NAMES[$i]}" --memory 2g --network "$NET" -p "$((19300 + i)):9101" "${envs[@]}" \
    -v "$WORK/worker.json:/etc/streamcombiner/worker.json:ro" "$IMAGE" >/dev/null
done
docker run -d --name memgen --network "$NET" \
  -v "$ROOT/tests/perf/campaigns.yaml:/etc/streamcombiner/perf.yaml:ro" streamcombiner-go \
  generator --mode live --brokers kafka:19092 --redis redis:6379 --run-id "$RUN" \
  --http :8081 --campaigns /etc/streamcombiner/perf.yaml --impressions-per-sec "$RATE" >/dev/null

rss_mb() { # resident memory of a worker container's process, in MiB (0 if down)
  docker exec "$1" awk '/^VmRSS/ { printf "%.0f", $2 / 1024 }' /proc/1/status 2>/dev/null || echo 0
}
stored() {
  local i
  for i in 0 1 2; do curl -sf "http://127.0.0.1:$((19300 + i))/metrics" || true; done |
    counter impressions_stored
}
sample() { # sample PHASE
  local a b c s
  a=$(rss_mb memw-1) b=$(rss_mb memw-2) c=$(rss_mb memw-3) s=$(stored)
  echo "$LABEL,$1,$s,$a,$b,$c,$(awk -v m="$((a + b + c))" -v s="$s" \
    'BEGIN { printf "%.0f", (s > 0) ? m * 1048576 / s : 0 }')" >>"$OUT"
  log "$LABEL $1: stored $s, RSS ${a}+${b}+${c} MiB"
}

[[ $OUT == /dev/stdout || -s $OUT ]] ||
  echo "variant,phase,stored,rss_mb_w1,rss_mb_w2,rss_mb_w3,rss_bytes_per_stored" >"$OUT"
sleep "$GROW_S"
sample grown
for c in $(seq 1 "$CYCLES"); do
  docker kill --signal KILL memw-3 >/dev/null
  sleep "$DOWN_S"
  docker start memw-3 >/dev/null
  sleep "$UP_S"
  sample "cycle$c"
done
oom=$(for n in "${NAMES[@]}"; do docker inspect -f '{{.State.OOMKilled}}' "$n"; done | grep -c true || true)
((oom == 0)) || log "$LABEL: $oom worker(s) OOM-killed"
