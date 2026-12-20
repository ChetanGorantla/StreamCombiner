# Shared by tests/aws/demo.sh and tests/aws/measure.sh (sourced from the
# repository root): the stack's Terraform outputs, and running commands on
# its instances through SSM.

log() { echo "$(date +%T) $*"; }
die() { log "FAIL: $*"; exit 1; }

tf() { terraform -chdir=deploy/terraform output -raw "$1"; }
export AWS_REGION="$(tf region)"
RUN_ID="$(tf run_id)"
BUCKET="$(tf data_bucket)"
PARTS="$(tf partitions)"
APP="$(tf app_instance_id)"
INFRA="$(tf infra_instance_id)"
INFRA_IP="$(tf infra_ip)"
LAMBDA="$(tf lambda)"
PREFIX="${PREFIX:-streamcombiner}"
WORK="$(mktemp -d)"

# ssm INSTANCE SCRIPT: runs SCRIPT as root on INSTANCE, prints its stdout,
# fails if it fails.
ssm() {
  local id st
  id=$(aws ssm send-command --instance-ids "$1" --document-name AWS-RunShellScript \
    --parameters "$(jq -n --arg c "$2" '{commands: [$c], executionTimeout: ["1200"]}')" \
    --query Command.CommandId --output text)
  while :; do
    sleep 3
    st=$(aws ssm get-command-invocation --command-id "$id" --instance-id "$1" \
      --query Status --output text 2>/dev/null || echo Pending)
    case "$st" in Pending | InProgress | Delayed) ;; *) break ;; esac
  done
  aws ssm get-command-invocation --command-id "$id" --instance-id "$1" \
    --query StandardOutputContent --output text
  if [[ $st != Success ]]; then
    aws ssm get-command-invocation --command-id "$id" --instance-id "$1" \
      --query StandardErrorContent --output text >&2
    return 1
  fi
}

# wait_for_stack: both instances online in SSM, 3 workers running, and some
# output for every partition.
wait_for_stack() {
  until [[ $(aws ssm describe-instance-information --filters "Key=InstanceIds,Values=$APP,$INFRA" \
    --query 'length(InstanceInformationList[?PingStatus==`Online`])' --output text) == 2 ]]; do
    sleep 10
  done
  until [[ $(ssm "$APP" "docker ps --filter label=streamcombiner.role=worker -q | wc -l") -ge 3 ]]; do sleep 10; done
  until [[ $(aws s3api list-objects-v2 --bucket "$BUCKET" --prefix "$RUN_ID/output/v2/" \
    --max-keys 1 --query KeyCount --output text) -gt 0 ]]; do sleep 10; done
  sleep 120 # some output for every partition
}
