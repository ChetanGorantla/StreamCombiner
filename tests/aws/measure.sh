#!/usr/bin/env bash
# SLO measurements on the applied AWS stack (docs/RESULTS.md, "On AWS"): for
# each rate in RATES, throughput, events per worker CPU-second, p50/p99
# e2e latency, S3 write latency, and recovery after kill -9 of a worker.
# Rows go to docs/results/aws.csv. Leaves the generator at DEMO_RATE.
# Needs the AWS CLI with AWS_PROFILE (default streamcombiner), jq, terraform.
set -euo pipefail
cd "$(dirname "$0")/../.."
export AWS_PROFILE="${AWS_PROFILE:-streamcombiner}"
RATES="${RATES:-2000 10000 20000}"
DEMO_RATE="${DEMO_RATE:-2000}"
OUT="${OUT:-docs/results/aws.csv}"
source tests/aws/ssm.sh

remote() { # remote ENV...: the measurement script with ENV, on the app instance
  local script
  script=$(cat tests/perf/prom.sh tests/aws/measure-remote.sh | base64 | tr -d '\n')
  ssm "$APP" "echo $script | base64 -d > /tmp/sc-measure.sh && $* \
    RUN_ID=$RUN_ID PARTS=$PARTS INFRA_IP=$INFRA_IP CAMPAIGNS='$(cat tests/perf/campaigns.yaml)' \
    bash /tmp/sc-measure.sh"
}

wait_for_stack
TYPE=$(aws ec2 describe-instances --instance-ids "$APP" \
  --query 'Reservations[0].Instances[0].InstanceType' --output text)
[[ -s $OUT ]] || echo "app_instance,rate,events_per_s,events_per_cpu_s,worker_cores,p50_ms,p99_ms,write_p50_ms,write_p99_ms,max_lag_ms,stored,recovery_ms,worker_recovery_ms,ok" >"$OUT"
for rate in $RATES; do
  log "rate $rate on $TYPE: warm-up, window, kill -9 (~8 min)"
  row=$(remote "RATE=$rate" | awk 'NF { l = $0 } END { print l }')
  [[ $row == "$rate",* ]] || die "rate $rate: no measurement (got '$row')"
  log "rate $rate: $row"
  echo "$TYPE,$row" >>"$OUT"
done
remote "RATE=$DEMO_RATE MEASURE=0" >/dev/null
log "generator back at $DEMO_RATE/s; rows in $OUT"
