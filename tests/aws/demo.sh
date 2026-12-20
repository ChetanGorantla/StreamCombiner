#!/usr/bin/env bash
# Phase 6 demo (HANDOFF.md 11) on the stack deploy/terraform applied:
#   1. the stack is up and writing output;
#   2. reconcile through Athena (the Lambda's path) agrees exactly with an S3
#      listing, on output held still by pausing the generator;
#   3. the Lambda runs clean and the three alarms are OK;
#   4. kill -9 of a worker: the survivors take over, still clean;
#   5. injected Redis spend drift fires the spend alarm; rebuild-spend
#      repairs it and the alarm clears;
#   6. a forged output object (a copy of a real one under a new key) fires the
#      duplicate and conservation alarms. This one cannot be undone for the
#      run (output is never deleted), so it runs last; destroy afterwards.
# Needs the AWS CLI with AWS_PROFILE (default streamcombiner), jq, terraform.
set -euo pipefail
cd "$(dirname "$0")/../.."
export AWS_PROFILE="${AWS_PROFILE:-streamcombiner}"
ALARM_WAIT_S="${ALARM_WAIT_S:-900}"

source tests/aws/ssm.sh

go_tool() { # go_tool TOOL ARGS...: one of the Go tools, on the app instance
  ssm "$APP" "docker run --rm --network host streamcombiner-go $*"
}

reconcile() { # reconcile SOURCE
  go_tool reconcile --source "$1" --bucket "$BUCKET" --region "$AWS_REGION" \
    --redis "$INFRA_IP:6379" --run-id "$RUN_ID"
}

invoke() { # invoke: runs the Lambda now, prints its result
  aws lambda invoke --function-name "$LAMBDA" --cli-read-timeout 320 "$WORK/out.json" \
    --query FunctionError --output text >"$WORK/err"
  grep -q None "$WORK/err" || die "lambda failed: $(cat "$WORK/out.json")"
  jq -c '{Files, DuplicateBillable, ConservationMismatch, SpendDriftMicros, UnappliedFiles}' "$WORK/out.json"
}

wait_alarm() { # wait_alarm SUFFIX STATE: re-runs the Lambda until the alarm is in STATE
  local name="$PREFIX-$1" state deadline=$((SECONDS + ALARM_WAIT_S))
  while :; do
    state=$(aws cloudwatch describe-alarms --alarm-names "$name" \
      --query 'MetricAlarms[0].StateValue' --output text)
    [[ $state == "$2" ]] && break
    ((SECONDS < deadline)) || die "$name is $state after ${ALARM_WAIT_S}s, want $2"
    invoke >/dev/null
    sleep 30
  done
  log "alarm $name: $state"
}

log "1. waiting for the stack (run $RUN_ID, $PARTS partitions)"
wait_for_stack
log "workers up and writing"

log "2. S3 listing vs Athena, on output held still"
ssm "$APP" "docker stop generator" >/dev/null
sleep 20 # in-flight batches land
reconcile s3 | tee "$WORK/s3.txt"
reconcile athena | tee "$WORK/athena.txt"
ssm "$APP" "docker start generator" >/dev/null
grep -q "RECONCILE CLEAN" "$WORK/s3.txt" || die "S3 reconcile not clean"
diff <(grep -E '^(totals|files)' "$WORK/s3.txt") <(grep -E '^(totals|files)' "$WORK/athena.txt") ||
  die "Athena and S3 disagree"
log "Athena agrees with the S3 listing"

log "3. Lambda and alarms"
invoke
for a in duplicate-billable conservation-mismatch spend-drift; do wait_alarm "$a" OK; done

log "4. kill -9 a worker"
ssm "$APP" "docker kill --signal KILL worker-3" >/dev/null
sleep 60 # session timeout (10 s) + restore + replay
ssm "$APP" "docker start worker-3" >/dev/null
sleep 60
r=$(invoke)
log "after the kill: $r"
[[ $(jq .DuplicateBillable+.ConservationMismatch+.SpendDriftMicros <<<"$r") == 0 ]] || die "not clean after a kill"

log "5. inject spend drift"
DAY=$(date -u +%F)
ssm "$INFRA" "docker exec redis redis-cli HINCRBY $RUN_ID:spend:$DAY 1 12345" >/dev/null
r=$(invoke)
log "after the injection: $r"
[[ $(jq .SpendDriftMicros <<<"$r") == 12345 ]] || die "drift not detected"
wait_alarm spend-drift ALARM
# rebuild-spend's transaction watches every applied mark, and against real S3
# an attempt outlasts the gap between batches under live traffic (D-051):
# pause the traffic so the workers go quiet, rebuild, resume.
ssm "$APP" "docker stop generator" >/dev/null
sleep 20
go_tool rebuild-spend --bucket "$BUCKET" --region "$AWS_REGION" --redis "$INFRA_IP:6379" \
  --run-id "$RUN_ID" --day "$DAY" --partitions "$PARTS"
ssm "$APP" "docker start generator" >/dev/null
r=$(invoke)
log "after rebuild-spend: $r"
[[ $(jq .SpendDriftMicros <<<"$r") == 0 ]] || die "drift not repaired"
wait_alarm spend-drift OK

log "6. forge a duplicate output object"
src=""
for key in $(aws s3 ls "s3://$BUCKET/$RUN_ID/output/v2/p000/" | awk '{print $4}' | tail -40); do
  aws s3 cp "s3://$BUCKET/$RUN_ID/output/v2/p000/$key" "$WORK/candidate" >/dev/null
  if grep -q '"status":"BILLABLE"' "$WORK/candidate"; then
    src=$key
    break
  fi
done
[[ -n $src ]] || die "no recent p000 file with a billable click"
aws s3 cp "s3://$BUCKET/$RUN_ID/output/v2/p000/$src" \
  "s3://$BUCKET/$RUN_ID/output/v2/p000/b9999999999_forged.jsonl" >/dev/null
log "copied $src to p000/b9999999999_forged.jsonl"
r=$(invoke)
log "after the forgery: $r"
[[ $(jq '.DuplicateBillable > 0 and .ConservationMismatch > 0' <<<"$r") == true ]] || die "forgery not detected"
wait_alarm duplicate-billable ALARM
wait_alarm conservation-mismatch ALARM

log "PASS: the demo ran on AWS and every alarm fired on its injected fault"
log "the run now holds a forged object: terraform destroy when done"
