#!/usr/bin/env bash
# Delete a GlideFS metadata table. Refuses while deletion protection is on, unless --force-unprotect is given (an explicit act: it turns the
# protection off, then deletes). Usage: down.sh <table-name> [--force-unprotect]
set -euo pipefail
T=${1:?usage: down.sh <table-name> [--force-unprotect]}; export AWS_REGION=${AWS_REGION:-us-west-2} AWS_DEFAULT_REGION=${AWS_REGION:-us-west-2}
aws dynamodb describe-table --table-name "$T" >/dev/null 2>&1 || { echo "$T is already gone"; exit 0; }
dp=$(aws dynamodb describe-table --table-name "$T" --query Table.DeletionProtectionEnabled --output text)
if [ "$dp" = True ]; then
  [ "${2:-}" = --force-unprotect ] || { echo "$T has deletion protection on: refusing (pass --force-unprotect to delete it)" >&2; exit 1; }
  aws dynamodb update-table --table-name "$T" --no-deletion-protection-enabled >/dev/null
fi
aws dynamodb delete-table --table-name "$T" >/dev/null
aws dynamodb wait table-not-exists --table-name "$T"
echo "$T deleted"
