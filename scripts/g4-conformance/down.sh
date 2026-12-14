#!/bin/bash
export AWS_REGION=us-west-2
. ${G4_CONF_DIR:-$HOME/.cache/g4-conformance}/state.env
[ -n "${IID:-}" ] && { aws ec2 terminate-instances --instance-ids $IID >/dev/null 2>&1; aws ec2 wait instance-terminated --instance-ids $IID; }
aws ec2 delete-security-group --group-id $SG 2>&1 | tail -1
aws iam remove-role-from-instance-profile --instance-profile-name $R --role-name $R
aws iam delete-instance-profile --instance-profile-name $R
aws iam delete-role-policy --role-name $R --policy-name p
aws iam delete-role --role-name $R
[ -n "${STANDING:-}" ] || bash "$(dirname "${BASH_SOURCE[0]}")/../ddb-table/down.sh" $TBL --force-unprotect
aws s3 rm s3://$STD --recursive >/dev/null; aws s3api delete-bucket --bucket $STD
[ -z "${EXP:-}" ] || { aws s3 rm s3://$EXP --recursive >/dev/null 2>&1; aws s3api delete-bucket --bucket $EXP; }
echo teardown done
