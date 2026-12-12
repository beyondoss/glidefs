#!/bin/bash
# g4-conformance live legs: S3 Standard (+ multipart create-only probe), DynamoDB on-demand (unique version and counter+inc). Express is dropped (D17).
# Gate G4 (D23): the contract suite on every backend: S3 Standard, the production ObjectMetaStore, DynamoDB. <= 1,200 requests per leg (live::BUDGET, a panic past it).
# Everything is tagged beyond-proof=g4-conformance and removed by down.sh. Usage: live.sh <git-ref-of-glidefs-worktree-dir> [histories]
set -euo pipefail
export AWS_REGION=us-west-2 PATH=$HOME/.cargo/bin:$PATH
D=${G4_CONF_DIR:-$HOME/.cache/g4-conformance}; mkdir -p $D; WT=${1:?worktree}; HIST=${2:-25}
T=$(date +%s); ACC=696687216786
STD=bg4c$T-$ACC; TBL=${GFS_DDB_TABLE:-bg4c$T}; R=bg4c$T   # GFS_DDB_TABLE: the standing table (scripts/ddb-table/up.sh): used as it is, never created and never deleted here
VPC=vpc-04d5993a7891d4a08; SUBNET=subnet-0c9eb656ed4aca083
cat > $D/state.env <<S
STD=$STD
TBL=$TBL
STANDING=${GFS_DDB_TABLE:+1}
R=$R
S
# A failure after any create leaves tagged resources: tear down via down.sh (tolerates never-created ones). Success keeps them: the spot instance is still running the legs.
export G4_CONF_DIR=$D
trap 'rc=$?; if [ $rc -ne 0 ]; then bash "$(dirname "${BASH_SOURCE[0]}")/down.sh" || true; fi; exit $rc' EXIT
aws s3api create-bucket --bucket $STD --create-bucket-configuration LocationConstraint=us-west-2 >/dev/null
aws s3api put-bucket-tagging --bucket $STD --tagging 'TagSet=[{Key=beyond-proof,Value=g4-conformance}]'
if [ -z "${GFS_DDB_TABLE:-}" ]; then   # a throwaway table: the same definition production runs (deletion protection is turned off again by down.sh)
  bash "$(dirname "${BASH_SOURCE[0]}")/../ddb-table/up.sh" $TBL g4-conformance >/dev/null
  aws dynamodb tag-resource --resource-arn arn:aws:dynamodb:us-west-2:$ACC:table/$TBL --tags Key=beyond-proof,Value=g4-conformance
fi
SG=$(aws ec2 create-security-group --group-name $R --description g4-conformance --vpc-id $VPC --tag-specifications "ResourceType=security-group,Tags=[{Key=beyond-proof,Value=g4-conformance}]" --query GroupId --output text)
echo SG=$SG >> $D/state.env
aws iam create-role --role-name $R --assume-role-policy-document '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"ec2.amazonaws.com"},"Action":"sts:AssumeRole"}]}' --tags Key=beyond-proof,Value=g4-conformance >/dev/null
aws iam put-role-policy --role-name $R --policy-name p --policy-document "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Action\":\"s3:*\",\"Resource\":[\"arn:aws:s3:::$STD\",\"arn:aws:s3:::$STD/*\"]},{\"Effect\":\"Allow\",\"Action\":\"dynamodb:*\",\"Resource\":\"arn:aws:dynamodb:us-west-2:$ACC:table/$TBL\"}]}"
aws iam create-instance-profile --instance-profile-name $R >/dev/null
aws iam add-role-to-instance-profile --instance-profile-name $R --role-name $R
TGZ=$D/tree.tgz; git -C $WT archive --format=tar.gz -o $TGZ HEAD
aws s3 cp $TGZ s3://$STD/tree.tgz >/dev/null
TC=$(rustc --version | awk '{print $2}')
cat > $D/userdata.sh <<U
#!/bin/bash
exec > /var/log/sc.log 2>&1
export AWS_REGION=us-west-2 DEBIAN_FRONTEND=noninteractive HOME=/root
systemd-run --unit=sc-ttl --on-active=75m systemctl poweroff
fin() { aws s3 cp /var/log/sc.log s3://$STD/sc.log >/dev/null 2>&1; for f in /root/leg-*.log; do [ -f \$f ] && aws s3 cp \$f s3://$STD/\$(basename \$f) >/dev/null; done; echo done | aws s3 cp - s3://$STD/DONE >/dev/null; shutdown -h now; }
trap fin EXIT
apt-get update -qq; apt-get install -y -qq unzip curl
curl -fsSL --retry 5 -o /tmp/awscli.zip https://awscli.amazonaws.com/awscli-exe-linux-x86_64.zip; unzip -q /tmp/awscli.zip -d /tmp; /tmp/aws/install >/dev/null
apt-get install -y -qq build-essential pkg-config libssl-dev git cmake clang lld perl python3 protobuf-compiler libclang-dev
curl -fsSL --retry 5 -o /tmp/rustup-init https://static.rust-lang.org/rustup/archive/1.28.2/x86_64-unknown-linux-gnu/rustup-init; chmod +x /tmp/rustup-init
/tmp/rustup-init -y -q --default-toolchain $TC --profile minimal >/dev/null; . /root/.cargo/env
mkdir -p /root/tree; cd /root/tree; aws s3 cp s3://$STD/tree.tgz - | tar -xz
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 STORE_CONTRACT_HISTORIES=$HIST
cargo test -p glidefs --test store_contract --no-run 2>&1 | tail -5
eval "\$(aws configure export-credentials --format env)"  # the production builder reads no environment; the leg passes these as options, as a hosted runner does
for leg in "tests::live_tests::live_s3_standard_conforms BEYOND_S3_TEST_BUCKET=$STD" "tests::live_tests::live_s3_multipart_create_only BEYOND_S3_TEST_BUCKET=$STD" "tests::live_tests::live_dynamodb_conforms BEYOND_DDB_TEST_TABLE=$TBL" "meta_tests::live_tests::live_s3_standard_conforms BEYOND_S3_TEST_BUCKET=$STD" "meta_tests::live_tests::live_startup_probe_passes BEYOND_S3_TEST_BUCKET=$STD"; do
  set -- \$leg
  case \$1 in *${G4_ONLY:-}*) ;; *) continue;; esac   # G4_ONLY=dynamodb runs the DynamoDB leg alone
  n=\$(echo \$1 | sed 's/::/_/g')
  env \$2 cargo test -p glidefs --test store_contract -- --ignored --exact \$1 --nocapture > /root/leg-\$n.log 2>&1 || true
  aws s3 cp /root/leg-\$n.log s3://$STD/leg-\$n.log >/dev/null
done
U
sleep 12
AMI=$(aws ssm get-parameter --name /aws/service/canonical/ubuntu/server/24.04/stable/current/amd64/hvm/ebs-gp3/ami-id --query Parameter.Value --output text)
IID=$(aws ec2 run-instances --image-id $AMI --instance-type c8i.4xlarge --subnet-id $SUBNET --security-group-ids $SG --iam-instance-profile Name=$R --instance-initiated-shutdown-behavior terminate --instance-market-options 'MarketType=spot,SpotOptions={SpotInstanceType=one-time,InstanceInterruptionBehavior=terminate}' --block-device-mappings 'DeviceName=/dev/sda1,Ebs={VolumeSize=100,VolumeType=gp3,DeleteOnTermination=true}' --user-data file://$D/userdata.sh --tag-specifications "ResourceType=instance,Tags=[{Key=beyond-proof,Value=g4-conformance}]" --query 'Instances[0].InstanceId' --output text)
echo IID=$IID >> $D/state.env
echo launched $IID
python3 - <<PY
import json,fcntl,datetime
p='/home/jared/.cache/aws-queue/ledger.json'
with open('$HOME/.cache/aws-queue/ledger.json.lock','w') as l:
    fcntl.flock(l,fcntl.LOCK_EX)
    d=json.load(open(p)); d['instances'].append({"run":"g4-conformance","batch":"glidefs g4-conformance live legs","type":"c8i.4xlarge","az":"us-west-2b","instance_id":"$IID","ttl_min":75,"launched":datetime.datetime.utcnow().strftime('%Y-%m-%dT%H:%M:%SZ')})
    json.dump(d,open(p,'w'),indent=1)
PY
