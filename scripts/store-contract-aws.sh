#!/usr/bin/env bash
# The LIVE legs of the object-store contract (glidefs/tests/store_contract, the `live_*` tests, `-- --ignored`), run on a pooled AWS builder
# through model-run-aws.sh. No AWS credential lives in GitHub: the builder uses its instance role, nothing is copied. CI (rust.yml) runs the
# in-memory leg only.
#
#   scripts/store-contract-aws.sh [worktree]      (default: this repo; the tree must be clean and committed: the pass file names HEAD)
#
# Env: STORE_CONTRACT_S3_BUCKET   default beyond-proof-bpool-696687216786 (the bucket the builder role may use; objects live under
#                                 glidefs-store-contract/<run>/ and are deleted by the test; an unfinished multipart upload needs the bucket's abort rule)
#
# Legs: S3 Standard only. Main has no DynamoDB code, so its pk+sk DynamoDB legs were deleted (a layout nothing ships). The DynamoDB backend
# is #285 on layout-v51; its leg against glidefs-meta-test (pk only) belongs there, run from the homelab host (no IAM change to the builder role).
#
# Request budget (never load AWS): 20 histories x 4 clients x 9 calls = 720 nominal, plus cleanup (1 LIST + 1 DELETE per key + 1 LIST) and the
# stale-incarnation probe; the multipart probe is ~10. The leg PANICS past live::BUDGET = 1,200 requests (code, not convention). The count is
# printed from the test's own `requests: N of 1200` line.
#
# Pass file: ~/.cache/tmp/pgfs/store-contract/<sha9>.pass when every live leg that exists is green. A release gate requires it.
set -euo pipefail
WT=$(cd "${1:-$(dirname "$0")/..}" && pwd -P)
BUCKET=${STORE_CONTRACT_S3_BUCKET:-beyond-proof-bpool-696687216786}
[ -z "$(git -C "$WT" status --porcelain)" ] || { echo "store-contract: $WT is not clean: the pass file names a commit" >&2; exit 2; }
SHA9=$(git -C "$WT" rev-parse --short=9 HEAD)
NAME=store-contract-$SHA9
export MR_LAUNCH_TREE=${MR_LAUNCH_TREE:-$HOME/.cache/wt/gg-launch} PATH=$HOME/.cargo/bin:$PATH
ENVS="BEYOND_S3_TEST_BUCKET=$BUCKET STORE_CONTRACT_HISTORIES=20"
FILTER=live_; KIND=pass
LOG=$HOME/.cache/tmp/$NAME.log
timeout 3600 "$HOME/.cache/tmp/model-run-aws.sh" --worktree "$WT" --name "$NAME" --variant "@$ENVS" \
  -- -p glidefs --test store_contract -- "$FILTER" --ignored --test-threads=1 --nocapture 2>&1 | tee "$LOG"
grep -q "expect-green OK" "$LOG" || { echo "store-contract: RED ($LOG)" >&2; exit 1; }
RAW=$HOME/.cache/$NAME/aws-logs/v0.log
grep -E "requests: [0-9]+ of 1200|multipart create-only probe" "$RAW" || true
grep -E "^test result: ok\. [1-9][0-9]* passed; 0 failed; 0 ignored" "$RAW" >/dev/null || { echo "store-contract: no pass line in $RAW" >&2; exit 1; }
mkdir -p "$HOME/.cache/tmp/pgfs/store-contract"
{ echo "sha=$(git -C "$WT" rev-parse HEAD)"; echo "bucket=$BUCKET"; grep -E "^test result: ok" "$RAW"; grep -E "requests: [0-9]+ of 1200" "$RAW"; } >"$HOME/.cache/tmp/pgfs/store-contract/$SHA9.$KIND"
echo "store-contract: GREEN -> ~/.cache/tmp/pgfs/store-contract/$SHA9.$KIND"
