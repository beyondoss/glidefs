#!/usr/bin/env bash
# ONE re-runnable command: the same-harness fio baseline of a glidefs ref on a fresh AWS spot host with local NVMe.
#
#   scripts/perf-baseline-aws.sh [<ref>] [--runs 30] [--runtime 8] [--jobs a,b] [--modes zc,copy] [--type m5d.2xlarge] [--out-dir DIR]
#
# <ref> (default origin/main) is exported with `git archive` from this checkout and built ON the host (profile ci, features glidefs/ublk,
# the cross-compile workflow's RUSTFLAGS). The host boots the beyond host image (kernel with ublk zero-copy) via proof/aws/up.sh and is torn
# down by down.sh on every exit path. Per mode (zc, copy = GLIDEFS_FORCE_USER_COPY=1) one daemon runs scripts/multi-device-bench.toml with its
# cache on the instance-store NVMe; scripts/perf_baseline.py (reusing ublk_bench.py's export API) runs RUNS fio runs per job on a fresh export.
# Output (OUT_DIR, default ~/.cache/tmp/pgfs): perf-baseline-<sha9>.tsv (summary), .raw.tsv (one row per run), .meta.txt (host, kernel, node-hours).
# Env: BEYOND_WT = clean checkout of beyond main with proof/aws (default ~/.cache/wt/pgfs-perf-beyond).
set -uo pipefail
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
REPO=$(git -C "$HERE" rev-parse --show-toplevel)
REF=origin/main RUNS=30 RUNTIME=8 JOBS="" MODES="zc,copy" TYPE=m5d.2xlarge OUT_DIR=$HOME/.cache/tmp/pgfs
while [ $# -gt 0 ]; do
  case "$1" in
    --runs) RUNS=$2; shift 2 ;; --runtime) RUNTIME=$2; shift 2 ;; --jobs) JOBS=$2; shift 2 ;; --modes) MODES=$2; shift 2 ;;
    --type) TYPE=$2; shift 2 ;; --out-dir) OUT_DIR=$2; shift 2 ;;
    -h | --help) sed -n 2,12p "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    -*) echo "unknown arg $1" >&2; exit 2 ;; *) REF=$1; shift ;;
  esac
done
BEYOND_WT=${BEYOND_WT:-$HOME/.cache/wt/pgfs-perf-beyond}
[ -x "$BEYOND_WT/proof/aws/up.sh" ] || { echo "BEYOND_WT=$BEYOND_WT has no proof/aws/up.sh" >&2; exit 2; }
git -C "$REPO" fetch -q origin 2>/dev/null || true
SHA=$(git -C "$REPO" rev-parse --verify "$REF^{commit}") || exit 2
S9=${SHA:0:9}
mkdir -p "$OUT_DIR"
WORK=$(mktemp -d "$HOME/.cache/tmp/perf-aws.XXXXXX")
RUN="pgfs-perf-$S9-$(date +%d%H%M)"
LOGS=$OUT_DIR/perf-baseline-$S9.logs; mkdir -p "$LOGS"
export PROOF_SHARED_VPC=${PROOF_SHARED_VPC-build} PROOF_RUN=$RUN PROOF_NODES=1 PROOF_INSTANCE_TYPES=$TYPE PROOF_TTL_MINUTES=${TTL:-240} PROOF_MARKET=spot
export AWS_DEFAULT_REGION=us-west-2 AWS_REGION=us-west-2
T0=$(date +%s); IID=""; DOWN=0
teardown() {
  [ "$DOWN" = 0 ] || return 0; DOWN=1
  trap '' INT TERM HUP
  setsid bash -c 'cd "$1" && exec proof/aws/down.sh' _ "$BEYOND_WT" >"$LOGS/aws-down.log" 2>&1 </dev/null & wait $!
  local st=""; [ -z "$IID" ] || st=$(aws ec2 describe-instances --instance-ids "$IID" --query 'Reservations[0].Instances[0].State.Name' --output text 2>&1)
  local secs=$(( $(date +%s) - T0 ))
  printf 'teardown verified: %s state=%s; node-hours %s (%ss, 1 node)\n' "${IID:-none}" "${st:-n/a}" "$(awk -v s=$secs 'BEGIN{printf "%.2f", s/3600}')" "$secs" | tee -a "$LOGS/meta.txt"
  printf '%s %s %s %s node-hours=%s\n' "$(date -u +%FT%TZ)" "$RUN" "$TYPE" "${IID:-none}" "$(awk -v s=$secs 'BEGIN{printf "%.2f", s/3600}')" >> "$OUT_DIR/node-hours.log"
  rm -rf "$WORK"
}
trap teardown EXIT; trap 'exit 130' INT TERM HUP

echo "== ref $REF = $SHA; launching $TYPE spot ($RUN)" >&2
(cd "$BEYOND_WT" && proof/aws/up.sh) >"$LOGS/aws-up.log" 2>&1 || { echo "up.sh failed, see $LOGS/aws-up.log" >&2; exit 1; }
CACHE=$HOME/.cache/beyond-proof/$RUN
IP=$(jq -r '.[0].public_ip' "$CACHE/nodes.json"); IID=$(jq -r '.[0].id' "$CACHE/nodes.json")
SSHO=(-i "$CACHE/id_ed25519" -o StrictHostKeyChecking=accept-new -o UserKnownHostsFile="$WORK/kh" -o ConnectTimeout=15 -o ServerAliveInterval=15 -o ServerAliveCountMax=4 -o BatchMode=yes)
rssh() { timeout "${RT:-90}" ssh -n "${SSHO[@]}" "ubuntu@$IP" "$@"; }
for _ in $(seq 40); do rssh true 2>/dev/null && break; sleep 10; done
rssh true 2>/dev/null || { echo "host never accepted ssh" >&2; exit 1; }
echo "host $IID $IP" >&2

git -C "$REPO" archive --format=tgz -o "$WORK/tree.tgz" "$SHA"
cat >"$WORK/setup.sh" <<'SETUP'
set -euo pipefail
export DEBIAN_FRONTEND=noninteractive HOME=/home/ubuntu
sudo sed -i "s#http://[a-z0-9-]*\.ec2\.archive\.ubuntu\.com/ubuntu#http://archive.ubuntu.com/ubuntu#g" /etc/apt/sources.list.d/ubuntu.sources 2>/dev/null || true
sudo systemctl stop apt-daily.timer apt-daily-upgrade.timer apt-daily.service apt-daily-upgrade.service unattended-upgrades.service 2>/dev/null || true
sudo systemctl stop glidefs instd-compute instd-routing 2>/dev/null || true   # the host image's own services: nothing else may share the daemon port, NVMe or CPUs
sudo apt-get -o DPkg::Lock::Timeout=1200 update -qq
sudo apt-get -o DPkg::Lock::Timeout=1200 install -y -qq build-essential pkg-config libssl-dev git jq curl clang lld cmake fio python3 libclang-dev protobuf-compiler >/dev/null
curl -fsSL --retry 5 -o /tmp/rustup-init https://static.rust-lang.org/rustup/archive/1.28.2/x86_64-unknown-linux-gnu/rustup-init
echo "20a06e644b0d9bd2fbdbfd52d42540bdde820ea7df86e92e533c073da0cdd43c  /tmp/rustup-init" | sha256sum -c --quiet -
chmod +x /tmp/rustup-init; /tmp/rustup-init -y -q --default-toolchain stable --profile minimal >/dev/null
# the instance-store NVMe (not the EBS root) is the cache disk
D=""; for d in /dev/nvme*n1; do m=$(sudo cat /sys/block/$(basename $d)/device/model 2>/dev/null || true); case "$m" in *"Instance Storage"*) D=$d; break ;; esac; done
[ -n "$D" ] || { echo "no instance-store NVMe on this host" >&2; exit 1; }
sudo mkfs.ext4 -q -F "$D"; sudo mkdir -p /var/cache/glidefs-bench; sudo mount "$D" /var/cache/glidefs-bench; sudo chown ubuntu /var/cache/glidefs-bench
echo "$D" > ~/nvme.dev
mkdir -p ~/tree ~/out; tar -xzf ~/tree.tgz -C ~/tree
cp ~/perf_baseline.py ~/perf_summarize.py ~/tree/scripts/ 
. ~/.cargo/env
cd ~/tree; export RUSTFLAGS='--cfg=io_uring_skip_arch_check --cfg tokio_unstable' CARGO_INCREMENTAL=0
cargo build -p glidefs --profile ci --features glidefs/ublk 2>&1 | tail -3
sudo install -m 0755 target/ci/glidefs /usr/local/bin/glidefs-bench
sudo modprobe ublk_drv || true
fio --version
echo setup-done
SETUP
cat >"$WORK/run.sh" <<RUN
set -uo pipefail
cd ~/tree; rm -f ~/out/done
{ uname -r; echo "fio \$(fio --version)"; echo "nvme \$(cat ~/nvme.dev) \$(sudo cat /sys/block/\$(basename \$(cat ~/nvme.dev))/device/model)"; echo "cpu \$(nproc) \$(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2)"; } > ~/out/host.txt
for mode in $(echo "$MODES" | tr ',' ' '); do
  sudo rm -rf /var/cache/glidefs-bench/*
  envs=""; [ "\$mode" = copy ] && envs="GLIDEFS_FORCE_USER_COPY=1"
  sudo env \$envs RUST_LOG=info glidefs-bench run -c scripts/multi-device-bench.toml >~/out/daemon-\$mode.log 2>&1 &
  for _ in \$(seq 120); do curl -sf http://127.0.0.1:9113/health/ready >/dev/null && break; sleep 1; done
  curl -sf http://127.0.0.1:9113/health/ready >/dev/null || { echo "daemon not ready (\$mode)" >&2; tail -20 ~/out/daemon-\$mode.log; echo FAIL > ~/out/done; exit 1; }
  python3 scripts/perf_baseline.py --mode \$mode --runs $RUNS --runtime $RUNTIME ${JOBS:+--jobs $JOBS} --out ~/out/raw.tsv || { echo FAIL > ~/out/done; exit 1; }
  sed 's/\\x1b\\[[0-9;]*m//g' ~/out/daemon-\$mode.log | grep -oE 'zero-copy transport|masking kernel ZC|USER_COPY\\+pool|ublk device registered' | sort | uniq -c | sed "s/^/\$mode: /" > ~/out/transport-\$mode.txt
  sudo pkill -x glidefs-bench; sleep 3
done
python3 scripts/perf_summarize.py ~/out/raw.tsv > ~/out/summary.tsv
echo OK > ~/out/done
RUN
scp -q "${SSHO[@]}" "$WORK/tree.tgz" "$WORK/setup.sh" "$WORK/run.sh" "$HERE/perf_baseline.py" "$HERE/perf_summarize.py" "ubuntu@$IP:" || exit 1
RT=2400 rssh 'bash setup.sh' >"$LOGS/setup.log" 2>&1 || { echo "setup failed: $LOGS/setup.log" >&2; tail -20 "$LOGS/setup.log" >&2; exit 1; }
rssh 'nohup setsid bash run.sh >~/run.out 2>&1 </dev/null & echo started' >/dev/null || exit 1
deadline=$(( $(date +%s) + ${PERF_WAIT_MIN:-240} * 60 )); lost=0
while :; do
  rssh 'test -f ~/out/done' 2>/dev/null; rc=$?
  [ $rc = 0 ] && break
  if [ $rc = 255 ]; then lost=$((lost+1)); else lost=0; fi
  [ $lost -ge 15 ] && { echo "host unreachable 5 min (spot reclaimed?)" >&2; break; }
  [ "$(date +%s)" -gt "$deadline" ] && { echo "timed out" >&2; break; }
  sleep 30
done
rssh 'cat ~/run.out' >"$LOGS/run.out" 2>&1 || true
for f in host.txt raw.tsv summary.tsv transport-zc.txt transport-copy.txt daemon-zc.log daemon-copy.log done; do rssh "cat ~/out/$f" >"$LOGS/$f" 2>/dev/null || true; done
if [ "$(cat "$LOGS/done" 2>/dev/null)" = OK ]; then
  cp "$LOGS/raw.tsv" "$OUT_DIR/perf-baseline-$S9.raw.tsv"; cp "$LOGS/summary.tsv" "$OUT_DIR/perf-baseline-$S9.tsv"
  { echo "ref=$REF sha=$SHA type=$TYPE instance=$IID"; echo "ami=$(aws ec2 describe-instances --instance-ids "$IID" --query 'Reservations[0].Instances[0].ImageId' --output text)"; cat "$LOGS/host.txt"
    echo "runs=$RUNS runtime=${RUNTIME}s+2s ramp"; cat "$LOGS/transport-zc.txt" "$LOGS/transport-copy.txt" 2>/dev/null; } > "$OUT_DIR/perf-baseline-$S9.meta.txt"
  echo "OK: $OUT_DIR/perf-baseline-$S9.tsv"
else echo "FAILED (see $LOGS/run.out, $LOGS/daemon-*.log)" >&2; exit 1; fi
