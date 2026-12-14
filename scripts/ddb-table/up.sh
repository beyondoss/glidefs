#!/usr/bin/env bash
# The GlideFS metadata table (DynamoDB MetaStore backend), exactly as production runs it. Idempotent: a second run changes nothing it
# does not have to. Usage: up.sh <table-name> [purpose=test|prod]   (region us-west-2; override with AWS_REGION)
# Settings every deployment carries: on-demand billing, hash key `pk` (S) only, point-in-time recovery ON, deletion protection ON, SSE on
# (KMS, AWS-owned-key-free: the account's aws/dynamodb managed key), TTL OFF (the startup probe refuses a table with TTL: D4, no TTL roots).
# Prints the table name and ARN, which the pairing sentinel records (the TableId is read by the backend itself, not taken from here).
set -euo pipefail
T=${1:?usage: up.sh <table-name> [purpose]}; PURPOSE=${2:-test}; export AWS_REGION=${AWS_REGION:-us-west-2} AWS_DEFAULT_REGION=${AWS_REGION:-us-west-2}
if ! aws dynamodb describe-table --table-name "$T" >/dev/null 2>&1; then
  aws dynamodb create-table --table-name "$T" --billing-mode PAY_PER_REQUEST \
    --attribute-definitions AttributeName=pk,AttributeType=S --key-schema AttributeName=pk,KeyType=HASH \
    --deletion-protection-enabled --sse-specification Enabled=true,SSEType=KMS \
    --tags Key=beyond-proof,Value=glidefs-ddb Key=purpose,Value="$PURPOSE" >/dev/null
fi
aws dynamodb wait table-exists --table-name "$T"
# PITR and TTL are not settable at create time: converge them (both calls are idempotent).
aws dynamodb update-continuous-backups --table-name "$T" --point-in-time-recovery-specification PointInTimeRecoveryEnabled=true >/dev/null
ttl=$(aws dynamodb describe-time-to-live --table-name "$T" --query TimeToLiveDescription.TimeToLiveStatus --output text)
case $ttl in DISABLED) ;; *) echo "TTL is $ttl on $T: refusing (no TTL roots, D4)" >&2; exit 1;; esac
# converge the settings of a table that already existed
dp=$(aws dynamodb describe-table --table-name "$T" --query Table.DeletionProtectionEnabled --output text)
[ "$dp" = True ] || aws dynamodb update-table --table-name "$T" --deletion-protection-enabled >/dev/null
aws dynamodb describe-table --table-name "$T" --query 'Table.{name:TableName,arn:TableArn,id:TableId,status:TableStatus,billing:BillingModeSummary.BillingMode,deletion_protection:DeletionProtectionEnabled,sse:SSEDescription.Status}' --output json
aws dynamodb describe-continuous-backups --table-name "$T" --query ContinuousBackupsDescription.PointInTimeRecoveryDescription.PointInTimeRecoveryStatus --output text
