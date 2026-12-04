#!/usr/bin/env bash
# ONE re-runnable command: the same-harness fio baseline of a glidefs ref on a fresh AWS spot host with local NVMe.
#
#   scripts/perf-baseline-aws.sh [<ref>] [--runs 30] [--runtime 8] [--jobs a,b] [--modes zc,copy] [--type m5d.2xlarge] [--out-dir DIR]
#
# A/B on ONE host (kills the ~5-7% cross-host noise): add `--vs <refB>`. Both refs are built on the host; per run each ref in turn (A B A B ...)
#   gets a fresh daemon + fresh export + one fio run. Writes perf-ab-<A9>-<B9>.{tsv,raw.tsv,meta.txt,paired.tsv}; paired.tsv = median of the per-pair
#   ratio B/A with a 95% bootstrap CI (scripts/perf_paired.py). The summary tsv has modes <m>@<A9> / <m>@<B9>.
# <ref> (default origin/main) is exported with `git archive` from this checkout and built ON the host (profile ci, features glidefs/ublk,
# the cross-compile workflow's RUSTFLAGS). The host boots the beyond host image (kernel with ublk zero-copy) via proof/aws/up.sh and is torn
# down by down.sh on every exit path. Per mode (zc, copy = GLIDEFS_FORCE_USER_COPY=1) one daemon runs scripts/multi-device-bench.toml with its
# cache on the instance-store NVMe; scripts/perf_baseline.py (reusing ublk_bench.py's export API) runs RUNS fio runs per job on a fresh export.
# A spot reclaim mid-run is survived: complete (mode, job) units are kept, a new host is launched and only the missing units re-run (up to 3 hosts; hosts are recorded in meta).
# Output (OUT_DIR, default ~/.cache/tmp/pgfs): perf-baseline-<sha9>.tsv (summary), .raw.tsv (one row per run), .meta.txt (host, kernel, node-hours).
# Env: BEYOND_WT = clean checkout of beyond main with proof/aws (default ~/.cache/wt/pgfs-perf-beyond).
set -uo pipefail
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
REPO=$(git -C "$HERE" rev-parse --show-toplevel)
REF=origin/main REFB= RUNS=30 RUNTIME=8 JOBS="" MODES="zc,copy" TYPE=m5d.2xlarge OUT_DIR=$HOME/.cache/tmp/pgfs
while [ $# -gt 0 ]; do
  case "$1" in
    --runs) RUNS=$2; shift 2 ;; --runtime) RUNTIME=$2; shift 2 ;; --jobs) JOBS=$2; shift 2 ;; --modes) MODES=$2; shift 2 ;;
    --vs) REFB=$2; shift 2 ;; --type) TYPE=$2; shift 2 ;; --out-dir) OUT_DIR=$2; shift 2 ;;
    -h | --help) sed -n 2,12p "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    -*) echo "unknown arg $1" >&2; exit 2 ;; *) REF=$1; shift ;;
  esac
done
BEYOND_WT=${BEYOND_WT:-$HOME/.cache/wt/pgfs-perf-beyond}
[ -x "$BEYOND_WT/proof/aws/up.sh" ] || { echo "BEYOND_WT=$BEYOND_WT has no proof/aws/up.sh" >&2; exit 2; }
git -C "$REPO" fetch -q origin 2>/dev/null || true
SHA=$(git -C "$REPO" rev-parse --verify "$REF^{commit}") || exit 2
S9=${SHA:0:9}; SHAB=""; PREFIX=perf-baseline
if [ -n "$REFB" ]; then SHAB=$(git -C "$REPO" rev-parse --verify "$REFB^{commit}") || exit 2; S9=${S9}-${SHAB:0:9}; PREFIX=perf-ab; fi
mkdir -p "$OUT_DIR"
WORK=$(mktemp -d "$HOME/.cache/tmp/perf-aws.XXXXXX")
RUN="pgfs-perf-${SHAB:+ab-}${SHA:0:9}-$(date +%d%H%M)"
LOGS=$OUT_DIR/$PREFIX-$S9.logs; rm -rf "$LOGS"; mkdir -p "$LOGS"
export PROOF_SHARED_VPC=${PROOF_SHARED_VPC-build} PROOF_RUN=$RUN PROOF_NODES=1 PROOF_INSTANCE_TYPES=$TYPE PROOF_TTL_MINUTES=${TTL:-240} PROOF_MARKET=spot
export AWS_DEFAULT_REGION=us-west-2 AWS_REGION=us-west-2
T0=$(date +%s); AT0=$T0; IID=""; DOWN=0; HOSTSECS=0; ALLJOBS=randwrite_4k_fsync32,randwrite_4k_dsync,seqwrite_128k,mixed_4k_70r30w,randread_4k_cached; [ -n "$JOBS" ] || JOBS=$ALLJOBS
teardown() {
  [ "$DOWN" = 0 ] || return 0; DOWN=1
  trap '' INT TERM HUP
  setsid bash -c 'cd "$1" && exec proof/aws/down.sh' _ "$BEYOND_WT" >"$LOGS/aws-down.log" 2>&1 </dev/null & wait $!
  local st=""; [ -z "$IID" ] || st=$(aws ec2 describe-instances --instance-ids "$IID" --query 'Reservations[0].Instances[0].State.Name' --output text 2>&1)
  local secs=$(( HOSTSECS + $(date +%s) - AT0 ))
  printf 'teardown verified: %s state=%s; node-hours %s (%ss, 1 node)\n' "${IID:-none}" "${st:-n/a}" "$(awk -v s=$secs 'BEGIN{printf "%.2f", s/3600}')" "$secs" | tee -a "$LOGS/meta.txt"
  printf '%s %s %s %s node-hours=%s\n' "$(date -u +%FT%TZ)" "$RUN" "$TYPE" "${IID:-none}" "$(awk -v s=$secs 'BEGIN{printf "%.2f", s/3600}')" >> "$OUT_DIR/node-hours.log"
  rm -rf "$WORK"
}
trap teardown EXIT; trap 'exit 130' INT TERM HUP


HOSTS=""
launch_host() {
  AT0=$(date +%s); IID=""
  echo "== launching $TYPE spot ($RUN)" >&2
  # spot capacity for one type comes and goes: wait for it (up to ~40 min) rather than change the type, which would change the hardware
  local try; rm -f "$HOME/.cache/beyond-proof/$RUN/nodes.json"
  for try in $(seq 40); do
    (cd "$BEYOND_WT" && proof/aws/up.sh) >>"$LOGS/aws-up.log" 2>&1 && break
    tail -3 "$LOGS/aws-up.log" | grep -q "no capacity" || { echo "up.sh failed, see $LOGS/aws-up.log" >&2; return 1; }
    echo "no spot capacity for $TYPE, retry $try/40 in 60s" >&2; sleep 60
  done
  [ -s "$HOME/.cache/beyond-proof/$RUN/nodes.json" ] || { echo "no capacity for $TYPE after 40 tries" >&2; return 1; }
  CACHE=$HOME/.cache/beyond-proof/$RUN
  IP=$(jq -r '.[0].public_ip' "$CACHE/nodes.json"); IID=$(jq -r '.[0].id' "$CACHE/nodes.json"); HOSTS="$HOSTS $IID"
  SSHO=(-i "$CACHE/id_ed25519" -o StrictHostKeyChecking=accept-new -o UserKnownHostsFile="$WORK/kh" -o ConnectTimeout=15 -o ServerAliveInterval=15 -o ServerAliveCountMax=4 -o BatchMode=yes)
  for _ in $(seq 40); do rssh true 2>/dev/null && break; sleep 10; done
  rssh true 2>/dev/null || { echo "host never accepted ssh" >&2; return 1; }
  echo "host $IID $IP" >&2
}
rssh() { timeout "${RT:-90}" ssh -n "${SSHO[@]}" "ubuntu@$IP" "$@"; }
end_host() { HOSTSECS=$(( HOSTSECS + $(date +%s) - AT0 )); AT0=$(date +%s); }

git -C "$REPO" archive --format=tgz -o "$WORK/tree.tgz" "$SHA"
if [ -n "$SHAB" ]; then git -C "$REPO" archive --format=tgz -o "$WORK/tree-b.tgz" "$SHAB"; else : >"$WORK/tree-b.tgz"; fi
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
[ -s ~/tree-b.tgz ] && { mkdir -p ~/tree-b; tar -xzf ~/tree-b.tgz -C ~/tree-b; }
cp ~/perf_baseline.py ~/perf_summarize.py ~/tree/scripts/
. ~/.cargo/env
cd ~/tree; export RUSTFLAGS='--cfg=io_uring_skip_arch_check --cfg tokio_unstable' CARGO_INCREMENTAL=0
cargo build -p glidefs --profile ci --features glidefs/ublk 2>&1 | tail -3
sudo install -m 0755 target/ci/glidefs /usr/local/bin/glidefs-bench
sudo install -m 0755 target/ci/glidefs /usr/local/bin/glidefs-bench-a
if [ -d ~/tree-b ]; then   # B shares A's target dir: registry deps are built once
  (cd ~/tree-b && CARGO_TARGET_DIR=~/tree/target cargo build -p glidefs --profile ci --features glidefs/ublk 2>&1 | tail -3)
  sudo install -m 0755 ~/tree/target/ci/glidefs /usr/local/bin/glidefs-bench-b
fi
sudo modprobe ublk_drv || true
echo setup-done
SETUP
# run.sh <runs> <runtime> <ab labelA,labelB or -> <unit>...   unit = mode:job
cat >"$WORK/run.sh" <<'RUN'
set -uo pipefail
RUNS=$1; RUNTIME=$2; AB=$3; shift 3
cd ~/tree; rm -f ~/out/done ~/out/raw.tsv
{ uname -r; echo "fio $(fio --version)"; echo "nvme $(cat ~/nvme.dev) $(sudo cat /sys/block/$(basename $(cat ~/nvme.dev))/device/model)"; echo "cpu $(nproc) $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2)"; } > ~/out/host.txt
for mode in zc copy; do
  jobs=""; for u in "$@"; do [ "${u%%:*}" = "$mode" ] && jobs="$jobs,${u#*:}"; done
  [ -n "$jobs" ] || continue
  if [ "$AB" != - ]; then   # python manages the daemons: one per ref per run
    python3 scripts/perf_baseline.py --mode $mode --runs $RUNS --runtime $RUNTIME --jobs "${jobs#,}" --out ~/out/raw.tsv --ab "${AB%,*}=/usr/local/bin/glidefs-bench-a,${AB#*,}=/usr/local/bin/glidefs-bench-b" || { echo FAIL > ~/out/done; exit 1; }
    sed 's/\x1b\[[0-9;]*m//g' ~/out/daemon-$mode.log | grep -oE 'zero-copy transport|masking kernel ZC|USER_COPY\+pool|ublk device registered' | sort | uniq -c | sed "s/^/$mode: /" > ~/out/transport-$mode.txt
    continue
  fi
  sudo rm -rf /var/cache/glidefs-bench/*
  envs=""; [ "$mode" = copy ] && envs="GLIDEFS_FORCE_USER_COPY=1"
  sudo env $envs RUST_LOG=info glidefs-bench run -c scripts/multi-device-bench.toml >~/out/daemon-$mode.log 2>&1 &
  for _ in $(seq 120); do curl -sf http://127.0.0.1:9113/health/ready >/dev/null && break; sleep 1; done
  curl -sf http://127.0.0.1:9113/health/ready >/dev/null || { echo "daemon not ready ($mode)" >&2; tail -20 ~/out/daemon-$mode.log; echo FAIL > ~/out/done; exit 1; }
  python3 scripts/perf_baseline.py --mode $mode --runs $RUNS --runtime $RUNTIME --jobs "${jobs#,}" --out ~/out/raw.tsv || { echo FAIL > ~/out/done; exit 1; }
  sed 's/\x1b\[[0-9;]*m//g' ~/out/daemon-$mode.log | grep -oE 'zero-copy transport|masking kernel ZC|USER_COPY\+pool|ublk device registered' | sort | uniq -c | sed "s/^/$mode: /" > ~/out/transport-$mode.txt
  sudo pkill -x glidefs-bench; sleep 3
done
echo OK > ~/out/done
RUN

RAW=$LOGS/raw.tsv; : >"$RAW"
# units whose last run (run=RUNS-1) is in $RAW
done_units() { awk -F'\t' -v l=$((RUNS-1)) 'NR>1 && $3==l {sub(/@.*/,"",$1); print $1":"$2}' "$RAW" | sort -u; }
remaining() { local d; d=$(done_units); for m in ${MODES//,/ }; do for j in ${JOBS//,/ }; do grep -qx "$m:$j" <<<"$d" || echo "$m:$j"; done; done; }
# merge the host's raw rows for complete units not yet kept
pull() {
  rssh 'cat ~/out/raw.tsv' >"$WORK/pull.tsv" 2>/dev/null || return 0
  [ -s "$WORK/pull.tsv" ] || return 0
  python3 - "$WORK/pull.tsv" "$RAW" "$RUNS" <<'PY'
import csv, sys
src, dst, runs = sys.argv[1], sys.argv[2], int(sys.argv[3])
rows = list(csv.reader(open(src), delimiter="\t")); hdr, rows = rows[0], rows[1:]
have = set(); old = list(csv.reader(open(dst), delimiter="\t")) if open(dst).read(1) else []
for r in old[1:]: have.add((r[0], r[1]))
last = {(r[0], r[1]) for r in rows if int(r[2]) == runs - 1}
keep = [r for r in rows if (r[0], r[1]) in last and (r[0], r[1]) not in have]
out = csv.writer(open(dst, "a"), delimiter="\t", lineterminator="\n")
if not old: out.writerow(hdr)
out.writerows(keep)
PY
}

ATT=0; RESULT=FAIL; ABARG=-; [ -z "$SHAB" ] || ABARG=${SHA:0:9},${SHAB:0:9}
while [ $ATT -lt 3 ]; do
  ATT=$((ATT+1)); UNITS=$(remaining | tr '\n' ' ')
  [ -n "${UNITS// /}" ] && true || { RESULT=OK; break; }
  echo "== attempt $ATT: units: $UNITS" >&2
  launch_host || { end_host; break; }
  scp -q "${SSHO[@]}" "$WORK/tree.tgz" "$WORK/tree-b.tgz" "$WORK/setup.sh" "$WORK/run.sh" "$HERE/perf_baseline.py" "$HERE/perf_summarize.py" "ubuntu@$IP:" || { end_host; continue; }
  if ! RT=3600 rssh 'bash setup.sh' >"$LOGS/setup.$ATT.log" 2>&1; then
    if grep -qE "Failed to fetch|Temporary failure|Could not resolve|Connection (failed|timed out)|Timeout was reached|Operation too slow" "$LOGS/setup.$ATT.log" || ! rssh true 2>/dev/null; then echo "setup transient failure / host lost, retrying on a new host" >&2; end_host; continue; fi
    echo "setup failed: $LOGS/setup.$ATT.log" >&2; tail -20 "$LOGS/setup.$ATT.log" >&2; end_host; break
  fi
  rssh "nohup setsid bash run.sh $RUNS $RUNTIME $ABARG $UNITS >~/run.out 2>&1 </dev/null & echo started" >/dev/null || { end_host; continue; }
  deadline=$(( $(date +%s) + ${PERF_WAIT_MIN:-240} * 60 )); lost=0; fin=""
  while :; do
    rssh 'test -f ~/out/done' 2>/dev/null; rc=$?
    if [ $rc = 0 ]; then fin=$(rssh 'cat ~/out/done' 2>/dev/null); break; fi
    if [ $rc = 255 ]; then lost=$((lost+1)); else lost=0; pull; fi
    [ $lost -ge 6 ] && { echo "host unreachable 3 min (spot reclaimed?)" >&2; break; }
    [ "$(date +%s)" -gt "$deadline" ] && { echo "timed out" >&2; break; }
    sleep 30
  done
  if [ -n "$fin" ]; then
    pull; rssh 'cat ~/run.out' >"$LOGS/run.$ATT.out" 2>&1 || true
    for f in host.txt transport-zc.txt transport-copy.txt daemon-zc.log daemon-copy.log; do rssh "cat ~/out/$f" >"$LOGS/$f.$ATT" 2>/dev/null || true; done
    end_host
    [ "$fin" = OK ] || { echo "run failed on the host: $LOGS/run.$ATT.out" >&2; break; }
  else
    echo "attempt $ATT lost its host $IID" | tee -a "$LOGS/meta.txt" >&2; end_host
  fi
done
[ -n "$(remaining)" ] || RESULT=OK
if [ "$RESULT" = OK ]; then
  cp "$RAW" "$OUT_DIR/$PREFIX-$S9.raw.tsv"
  python3 "$HERE/perf_summarize.py" "$RAW" > "$OUT_DIR/$PREFIX-$S9.tsv"
  { echo "ref=$REF sha=$SHA refB=$REFB shaB=$SHAB type=$TYPE hosts=$HOSTS"; echo "ami=$(aws ec2 describe-instances --instance-ids ${HOSTS##* } --query 'Reservations[0].Instances[0].ImageId' --output text)"
    cat "$LOGS"/host.txt.* 2>/dev/null | sort -u; echo "runs=$RUNS runtime=${RUNTIME}s+2s ramp"; cat "$LOGS"/transport-*.txt.* 2>/dev/null; } > "$OUT_DIR/$PREFIX-$S9.meta.txt"
  [ -z "$SHAB" ] || python3 "$HERE/perf_paired.py" "$RAW" "${SHA:0:9}" "${SHAB:0:9}" > "$OUT_DIR/$PREFIX-$S9.paired.tsv"
  echo "OK: $OUT_DIR/$PREFIX-$S9.tsv"
else echo "FAILED, missing: $(remaining | tr '\n' ' ') (see $LOGS)" >&2; exit 1; fi
