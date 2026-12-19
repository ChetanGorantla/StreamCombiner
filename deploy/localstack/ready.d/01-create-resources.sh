#!/bin/bash
# Runs inside LocalStack once it is ready. Creates the output/checkpoint bucket
# and the partition-ownership table (HANDOFF.md 5.4). Idempotent.
set -euo pipefail

BUCKET="${SC_BUCKET:-streamcombiner}"
TABLE="${SC_TABLE:-streamcombiner-partitions}"

if ! awslocal s3api head-bucket --bucket "$BUCKET" 2>/dev/null; then
  awslocal s3api create-bucket --bucket "$BUCKET" > /dev/null
fi

if ! awslocal dynamodb describe-table --table-name "$TABLE" > /dev/null 2>&1; then
  awslocal dynamodb create-table --table-name "$TABLE" \
    --attribute-definitions AttributeName=pk,AttributeType=S \
    --key-schema AttributeName=pk,KeyType=HASH \
    --billing-mode PAY_PER_REQUEST > /dev/null
fi

echo "localstack-init: bucket=$BUCKET table=$TABLE"
