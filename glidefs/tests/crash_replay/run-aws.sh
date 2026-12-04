#!/usr/bin/env bash
# Run the crash-replay harness on a throwaway AWS spot node and tear it down.
#
#   tests/crash_replay/run-aws.sh --beyond <checkout with proof/aws/up.sh> [--name pgfs-crash] [--type c8i.4xlarge]
#                                 [--ttl-min 240] [--keep-logs] [-- <crash_replay.py args, e.g. --ops 60000 --points 150>]
#
# Does: proof/aws/up.sh (spot, us-west-2) -> ship this checkout (git ls-files -co) -> build glidefs + ublk_cleanup
#       (the release workflow's profile/features/RUSTFLAGS, `ci` profile) -> crash_replay.py run -> copy results
#       back to $OUT (default ./crash-replay-results/<utc stamp>) -> proof/aws/down.sh. Teardown runs on exit, error
#       and interrupt, in its own session; node-hours (launch to verified teardown) are appended to $OUT/node-hours.txt.
# Needs: aws CLI credentials, jq, ssh, and a beyond checkout (it owns the AWS plumbing: VPC, key pair, sweep, ledger).
# The node's kernel needs dm-log-writes and ublk (the beyond host image's 7.0 aws kernel has both).
set -uo pipefail
BEYOND="" NAME=pgfs-crash TYPE=c8i.4xlarge TTL=240
while [ $# -gt 0 ]; do
  case "$1" in
    --beyond) BEYOND=${2:-}; shift 2 ;;
    --name) NAME=${2:-}; shift 2 ;;
    --type) TYPE=${2:-}; shift 2 ;;
    --ttl-min) TTL=${2:-}; shift 2 ;;
    --) shift; break ;;
    *) echo "unknown arg: $1" >&2; exit 2 ;;
  esac
done
[ -x "$BEYOND/proof/aws/up.sh" ] || { echo "--beyond must be a beyond checkout (proof/aws/up.sh)" >&2; exit 2; }
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
ROOT=$(git -C "$HERE" rev-parse --show-toplevel)
OUT=${OUT:-$PWD/crash-replay-results/$(date -u +%Y%m%dT%H%M%SZ)}
mkdir -p "$OUT"
WORK=$(mktemp -d "${TMPDIR:-$HOME/.cache}/crash-replay.XXXXXX")
export PROOF_SHARED_VPC=${PROOF_SHARED_VPC-build} PROOF_RUN=$NAME PROOF_NODES=1 PROOF_INSTANCE_TYPES=$TYPE PROOF_TTL_MINUTES=$TTL PROOF_MARKET=spot
export AWS_DEFAULT_REGION=us-west-2 AWS_REGION=us-west-2
[ -n "${PROOF_HOST_IMAGE:-}" ] || { [ -s ~/.cache/tmp/aws-host-image ] && export PROOF_HOST_IMAGE=$(cat ~/.cache/tmp/aws-host-image); }
CACHE=${PROOF_CACHE:-$HOME/.cache/beyond-proof}/$NAME
T0=$(date +%s) IID="" DOWN=0
teardown() {
  [ "$DOWN" = 0 ] || return 0
  DOWN=1
  trap '' INT TERM HUP
  echo "== teardown ($NAME)" >&2
  setsid bash -c 'cd "$1" && exec proof/aws/down.sh' _ "$BEYOND" >"$OUT/aws-down.log" 2>&1 </dev/null &
  wait $!
  local st="no-instance"
  [ -z "$IID" ] || st=$(aws ec2 describe-instances --instance-ids "$IID" --query 'Reservations[0].Instances[0].State.Name' --output text 2>&1)
  local secs=$(($(date +%s) - T0))
  echo "teardown verified: ${IID:-none} state=$st; node-hours $(awk "BEGIN{printf \"%.2f\", $secs/3600}") ($TYPE spot, ${secs}s launch to teardown)" | tee -a "$OUT/node-hours.txt" >&2
  rm -rf "$WORK"
}
trap teardown EXIT
trap 'exit 130' INT TERM HUP

(cd "$BEYOND" && proof/aws/up.sh) >"$OUT/aws-up.log" 2>&1 || { echo "up.sh failed, see $OUT/aws-up.log" >&2; exit 1; }
IP=$(jq -r '.[0].public_ip' "$CACHE/nodes.json")
IID=$(jq -r '.[0].id' "$CACHE/nodes.json")
echo "node $IID $IP" | tee "$OUT/node.txt" >&2
SSHO=(-i "$CACHE/id_ed25519" -o StrictHostKeyChecking=accept-new -o UserKnownHostsFile="$WORK/kh" -o ConnectTimeout=15 -o ServerAliveInterval=15 -o ServerAliveCountMax=4 -o BatchMode=yes)
rssh() { ssh -n "${SSHO[@]}" "ubuntu@$IP" "$@"; }
for _ in $(seq 40); do timeout 30 ssh -n "${SSHO[@]}" "ubuntu@$IP" true 2>/dev/null && break; sleep 10; done

(cd "$ROOT" && git ls-files -co --exclude-standard -z | tar --null -T - -czf "$WORK/tree.tgz") || exit 1
cat >"$WORK/setup.sh" <<'EOF'
set -euo pipefail
export DEBIAN_FRONTEND=noninteractive HOME=/home/ubuntu
sudo sed -i "s#http://[a-z0-9-]*\.ec2\.archive\.ubuntu\.com/ubuntu#http://archive.ubuntu.com/ubuntu#g" /etc/apt/sources.list.d/ubuntu.sources
sudo systemctl stop apt-daily.timer apt-daily-upgrade.timer apt-daily.service apt-daily-upgrade.service unattended-upgrades.service 2>/dev/null || true
sudo apt-get -o DPkg::Lock::Timeout=1200 update -qq
sudo apt-get -o DPkg::Lock::Timeout=1200 install -y -qq build-essential pkg-config libssl-dev git jq curl cmake clang lld perl python3 musl-tools cpio protobuf-compiler inotify-tools e2fsprogs util-linux >/dev/null
curl -fsSL --retry 5 -o /tmp/rustup-init https://static.rust-lang.org/rustup/archive/1.28.2/x86_64-unknown-linux-gnu/rustup-init
echo "20a06e644b0d9bd2fbdbfd52d42540bdde820ea7df86e92e533c073da0cdd43c  /tmp/rustup-init" | sha256sum -c --quiet -
chmod +x /tmp/rustup-init
/tmp/rustup-init -y -q --default-toolchain stable --profile minimal >/dev/null
mkdir -p ~/tree ~/logs; tar -xzf ~/tree.tgz -C ~/tree
. ~/.cargo/env
cd ~/tree
export RUSTFLAGS='--cfg=io_uring_skip_arch_check --cfg tokio_unstable' CARGO_TARGET_DIR=$HOME/target
cargo build -p glidefs --profile ci --features glidefs/ublk --bin glidefs --bin ublk_cleanup
sudo modprobe dm_log_writes && sudo modprobe ublk_drv
echo setup-done
EOF
cat >"$WORK/run.sh" <<'EOF'
cd ~/tree/glidefs/tests/crash_replay
sudo python3 crash_replay.py run --glidefs ~/target/ci/glidefs --ublk-cleanup ~/target/ci/ublk_cleanup --out ~/cr-out "$@" >~/logs/run.log 2>&1
echo $? >~/logs/run.rc
EOF
scp -q "${SSHO[@]}" "$WORK/tree.tgz" "$WORK/setup.sh" "$WORK/run.sh" "ubuntu@$IP:" || exit 1
timeout 1800 ssh -n "${SSHO[@]}" "ubuntu@$IP" 'bash setup.sh' >"$OUT/setup.log" 2>&1 || { echo "setup failed, see $OUT/setup.log" >&2; exit 1; }
ARGS=""
[ $# -eq 0 ] || ARGS=$(printf '%q ' "$@")  # printf '%q' with no args prints '' (an empty argument: argparse exits 2)
rssh "rm -rf ~/cr-out ~/logs/run.rc; nohup setsid bash run.sh $ARGS >/dev/null 2>&1 </dev/null & echo started" >/dev/null || exit 1
deadline=$(($(date +%s) + ${CR_WAIT_MIN:-180} * 60))
while ! rssh 'test -f ~/logs/run.rc' 2>/dev/null; do
  [ "$(date +%s)" -lt "$deadline" ] || { echo "timed out waiting for the run" >&2; break; }
  sleep 20
done
rssh 'cat ~/logs/run.log' >"$OUT/run.log" 2>/dev/null
# results only: no log.img / base.img (hundreds of MB), no per-state daemon logs of passing states (the harness deletes those)
rssh 'cd ~/cr-out && tar -czf - --exclude=log.img --exclude=base.img --exclude=s3journal .' | tar -xzf - -C "$OUT" 2>/dev/null
rc=$(rssh 'cat ~/logs/run.rc' 2>/dev/null)
echo "results: $OUT (harness exit ${rc:-none}; 1 = some FAIL/RECOVERY_FAIL, which is evidence, not a harness error)"
grep SUMMARY "$OUT/run.log" || true
