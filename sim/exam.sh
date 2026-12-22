#!/usr/bin/env bash
# sim/exam.sh [bug ...]: puts each old bug back, one build each, and asks random stories to find it. All bugs by default. See EXAM.md.
#   SEEDS=1000   the budget of each bug, in stories          CHUNK=200   how often it looks, and stops
#   CONTROL=file the failures without any bug, from an earlier run of the same tree (saves that run)
#   SEED=0       which stories: seeds from SEED million on, or with EXPLORE the campaign of that seed
#   EXPLORE=1    the stories are `explore`'s, which learn from each other, in place of `run`'s: the whole budget at once, no control run, and
#                a failing plan must itself break nothing in the build without the bug
# A bug is found by a seed that breaks one of its promises and that breaks nothing without the bug, and whose plan, under 20 other schedules,
# the build without the bug does not break that way either: a mutant reorders a story, so one seed alone can land on a bug both builds have.
# Exits 0 only if every bug asked for is found.
# A script and not a subcommand: a bug is a cargo feature, so each one is another binary, and the binary cannot build itself.
set -euo pipefail
cd "$(dirname "$0")/.."
SEEDS=${SEEDS:-1000} CHUNK=${CHUNK:-200} EXPLORE=${EXPLORE:-}
# A failure's number: its seed, or its place in the campaign.
FIRST=$((${SEED:-0} * 1000000))
[[ -z $EXPLORE ]] || CHUNK=$SEEDS FIRST=0
OUT=$(realpath -m "${CARGO_TARGET_DIR:-target}")/exam

# bug | mutant features | the rule/kind that counts (an extended regular expression)
LOSS='data/|ownership/|copies/'
MARK='ownership/served_a_lost_cache|data/lost'
BUGS="
436|mut_fence_decides_on_stale_read|progress/wrong_refusal
438|mut_attach_verdict_on_first_read|$MARK
bug22|mut_cache_loss_today|$MARK
bug23|mut_create_births_no_mark|$MARK
bug26|mut_fork_retry_unjudged|$MARK
82|mut_fence_admits_older_tok,mut_seize_admits_lower|$LOSS
136|mut_fork_keeps_stamp|progress/wrong_refusal
292e7ac|mut_flush_publishes_past_skips|data/|copies/
362|mut_gc_manifest_unsplit|storage/(missing|corrupt|unreadable|gc_failed)
379|mut_f1_today|data/
213|mut_lease_always|storage/leak
bug28|mut_corrupt_lease_reads_free|storage/
bug30|mut_abandon_skips_blob_and_layer_leases|storage/
bug31|mut_layer_blob_unfenced|storage/
bug31b|mut_abandon_skips_bless_lease|storage/
406-wal|mut_wal_release_ungated|progress/|data/
403|mut_creating_seen_forgotten|storage/leak
252|mut_skip_post_claim_head|storage/missing
240-scan|mut_scan_heads_last|storage/(missing|corrupt)
240-fork|mut_g3_no_recheck|storage/(missing|corrupt)|copies/
239|mut_scratch_marker_reclaimable|storage/missing
201|mut_gc_head_error_reads_absent|storage/missing
195|mut_restart_forgets_token|progress/|data/
141|mut_closed_tag_still_cuts|progress/wrong_refusal|copies/
77|mut_zc_partial_ignores_eviction|data/|copies/
61|mut_clean_taken_as_present|data/
bug29|mut_drain_alone_clears_mark|$MARK
rollback-mark|mut_rollback_keeps_mark|progress/|ownership/
c2-detach|mut_c2_today|progress/|$LOSS
ddb-head-bound|mut_head_write_unbounded|progress/
handoff-early|mut_h_succ_serves_today|data/
landed-put|mut_ambiguous_not_landed|progress/|storage/
write-syncing|mut_write_keeps_syncing|data/
d1|mut_d1_today|data/
d2-fua|mut_d2_today|data/
d5b|mut_d5b_today|data/
d7b|mut_d7b_today|data/
d9|mut_d9_today|data/
h2-marker|mut_h2_today|data/
f16|mut_f16_today|data/
f17|mut_f17_today|data/
f18|mut_f18_today|data/
f19|mut_f19_today|data/
failed-sync|mut_failed_sync_forgotten|data/
restart|mut_restart_is_power_loss|data/
"

names=" $(cut -d'|' -f1 <<<"$BUGS" | xargs) "
for want in "$@"; do
  [[ $names == *" $want "* ]] || { echo "no bug named $want; there are:$names" >&2; exit 2; }
done

build() { # features, into $2
  cargo build -q -p glidefs-sim ${1:+--features "$1"} >"$OUT/build.log" 2>&1 || return 1
  cp "${CARGO_TARGET_DIR:-target}/debug/glidefs-sim" "$2"
}

stories() { # binary, directory, first seed, end
  local status=0
  if [[ -n $EXPLORE ]]; then
    (cd "$2" && "$1" explore --seed "${SEED:-0}" --stories "$SEEDS" --log stories.log >>run.log 2>&1) || status=$?
  else
    (cd "$2" && "$1" run --seeds "$((FIRST + $3))..$((FIRST + $4))" --twice-one-in 0 >>run.log 2>&1) || status=$?
  fi
  # 1 is "a story failed", which is what is asked; anything else means no story was judged.
  ((status <= 1)) || { tail -5 "$2/run.log" >&2; exit 2; }
}

failed() { # directory: "seed rule/kind" of every saved failure, lowest seed first
  mkdir -p "$1/failures" # a run without a failure makes none
  find "$1/failures" -name '*.json' -printf '%f\n' 2>/dev/null | sed -E 's/^([^-]+)-(.+)-([0-9]+)\.json$/\3 \1\/\2/' | sort -n
}

rm -rf "$OUT" && mkdir -p "$OUT/control"
build "" "$OUT/sim-control" || { cat "$OUT/build.log"; exit 2; }
SECONDS=0
if [[ -n $EXPLORE ]]; then # another build's campaign is other stories: each failure is judged by its own replay (`quiet`)
  : >"$OUT/control.failed"
elif [[ -n ${CONTROL:-} ]]; then # an earlier run's answer for the same tree and SEEDS: "seed rule/kind", one a line
  cp "$CONTROL" "$OUT/control.failed"
else
  stories "$OUT/sim-control" "$OUT/control" 0 "$SEEDS"
  failed "$OUT/control" >"$OUT/control.failed"
fi
[[ -n $EXPLORE ]] || echo "control: $(wc -l <"$OUT/control.failed") of $SEEDS seeds fail without any bug, in $SECONDS s on $(nproc) cores: $(cut -d' ' -f2 "$OUT/control.failed" | sort | uniq -c | xargs)"

# Whether the build without the bug breaks nothing in this very story; only `explore` needs to ask, the control run having answered for `run`.
quiet() { # failure file
  [[ -n $EXPLORE ]] || return 0
  local said
  said=$("$OUT/sim-control" replay "$1") || true
  ! grep -q '^VIOLATION' <<<"$said"
}

# Whether the build without the bug keeps those promises through this failure's plan, whatever the schedule.
kept() { # failure file, keys
  local n said
  for n in $(seq 1000001 1000020); do
    sed -E "s/(\"seed\": *)[0-9]+/\1$n/g" "$1" >"$OUT/reseeded.json"
    said=$("$OUT/sim-control" replay "$OUT/reseeded.json") || true
    ! grep -qE "^VIOLATION ($2)" <<<"$said" || return 1
  done
}

missed=0
while IFS='|' read -r name features keys; do
  [[ -n $name ]] && { (($# == 0)) || [[ " $* " == *" $name "* ]]; } || continue
  dir=$OUT/$name && mkdir -p "$dir"
  if ! build "$(sed 's|[^,]*|glidefs/&|g' <<<"$features")" "$dir/sim"; then
    echo "$name	BUILD FAILED	$(grep -m3 -E '^error' "$OUT/build.log" | xargs)"
    missed=1
    continue
  fi
  SECONDS=0 found= other= shared=0
  for ((from = 0; from < SEEDS; from += CHUNK)); do
    to=$((from + CHUNK < SEEDS ? from + CHUNK : SEEDS))
    stories "$dir/sim" "$dir" "$from" "$to"
    echo "$name: $to stories at $SECONDS s, $(failed "$dir" | wc -l) failed" >&2
    # Failures at seeds the control passes are the bug's doing.
    new=$(failed "$dir" | awk 'FILENAME != "-" { control[$1]; next } !($1 in control)' "$OUT/control.failed" -)
    while read -r seed key; do
      [[ -n $seed ]] && ((seed >= FIRST + from)) || continue
      if quiet "$dir/failures/${key/\//-}-$seed.json" && kept "$dir/failures/${key/\//-}-$seed.json" "$keys"; then
        found="$seed $key"
        break
      fi
      shared=$((shared + 1))
      echo "$name: seed $seed $key set aside at $SECONDS s: the build without the bug fails its plan too" >&2
    done < <(awk -v keys="^($keys)" '$2 ~ keys' <<<"$new")
    [[ -n $found ]] && break
  done
  other=$(awk -v keys="^($keys)" 'NF && $2 !~ keys { n[$2]++; if (!($2 in s)) s[$2] = $1 } END { for (k in n) printf "%s x%d (seed %d); ", k, n[k], s[k] }' <<<"$new")
  hits=$(awk -v keys="^($keys)" '$2 ~ keys' <<<"$new" | grep -c . || true)
  ((shared == 0)) || other+="$shared failing seeds set aside: the build without the bug fails their plan too"
  if [[ -n $found ]]; then
    echo "$name	found	after $((${found%% *} - FIRST + 1)) seeds, $SECONDS s	${found#* }	of $hits failures under its keys	${other:+also: $other}"
  else
    echo "$name	MISSED	in $SEEDS seeds, $SECONDS s	of $hits failures under its keys	${other:+other keys: $other}"
    missed=1
  fi
done <<<"$BUGS"
exit $missed
