#!/usr/bin/env bash
# The chaos game day (docs/RUNBOOKS.md): a fresh three-node cluster in Docker under open-loop load
# from the real client, then one fault after another. For each step it reports the client
# errors, how long until the cluster was healthy again, and the worst latency, then holds the
# load and checks that every replica holds identical state. At the end it stops the load, which
# reads back every key: no acknowledged write may be lost.
#
#   docker/chaos/gameday.sh                       # every step, 2,000 requests/s
#   docker/chaos/gameday.sh --steps kill-leader,pause-leader --rate 5000
#   docker/chaos/gameday.sh --compact-every 50    # snapshots all the time
#   docker/chaos/gameday.sh --quorum-loss         # also lose quorum and recreate the cluster
#
# Options: --rate N, --steps LIST, --fault-seconds S (how long a partition or pause lasts, 15),
# --compact-every N, --overload-rate N (30000), --quorum-loss, --keep (leave the cluster running),
# --out DIR. SKIP_BUILD=1 reuses the images. Results go to docker/chaos/out/gameday-TIME/
# (report.md, events.log, load.csv, load.log, cluster.log). Exits 0 only if every step passed.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
ALL_STEPS=baseline,kill-leader,kill-follower,partition-leader,pause-leader,leave-rejoin,remove-dead,scale-out-in,rolling-restart,overload
STEPS=$ALL_STEPS
RATE=2000
QUORUM_LOSS=
OUT=
while [ $# -gt 0 ]; do
  case "$1" in
    --rate) RATE=$2; shift 2 ;;
    --steps) STEPS=$2; shift 2 ;;
    --fault-seconds) export FAULT_S=$2; shift 2 ;;
    --compact-every) export COMPACTION_EVERY=$2; shift 2 ;;
    --overload-rate) export OVERLOAD_RATE=$2; shift 2 ;;
    --quorum-loss) QUORUM_LOSS=1; shift ;;
    --keep) export KEEP=1; shift ;;
    --out) OUT=$2; shift 2 ;;
    *) echo "unknown option $1 (see the comment at the top of $0)" >&2; exit 2 ;;
  esac
done
OUT=${OUT:-$ROOT/docker/chaos/out/gameday-$(date +%Y%m%dT%H%M%S)}
mkdir -p "$OUT"
OUT=$(cd "$OUT" && pwd)
# shellcheck source=lib.sh
. "$ROOT/docker/chaos/lib.sh"
export LOAD_ARGS="--rate $RATE ${LOAD_EXTRA:-}"

REPORT=$OUT/report.md
failed=0
trap cluster_down EXIT

build
cluster_up
start_load
{
  echo "# Game day $(date '+%Y-%m-%d %H:%M')"
  echo
  echo "Three nodes, ${RATE} requests/s (half reads), compaction every ${COMPACTION_EVERY:-10000} entries."
  echo "Recovery is seconds until the cluster was healthy again (after the heal, for partitions and pauses)."
  echo
  echo "| Step | Result | Recovery (s) | Requests | Errors | Outcome unknown | Seconds with errors | Worst write p99 (ms) | Max latency (ms) | Replicas identical |"
  echo "|---|---|---|---|---|---|---|---|---|---|"
} > "$REPORT"

for step in ${STEPS//,/ }; do
  t0=$(date +%s)
  result=ok
  case "$step" in
    baseline) log "baseline: no fault for 20 s"; sleep 20; recovery=- ;;
    *)
      fn=fault_${step//-/_}
      declare -F "$fn" >/dev/null || die "unknown step $step"
      if ! recovery=$($fn); then
        result=FAILED
        recovery=-
      fi
      ;;
  esac
  t1=$(date +%s)
  sleep 5 # the load after recovery counts toward the step
  if [ "$result" = ok ] && converged; then same=yes; else same=NO; result=FAILED; fi
  read -r ops err unk bad p99 mx < <(window "$t0" "$(date +%s)")
  log "$step: $result, healthy after ${recovery} s, $err errors ($unk outcome unknown) in $ops requests, worst write p99 $p99 ms, max $mx ms, replicas identical: $same"
  echo "| $step | $result | $recovery | $ops | $err | $unk | $bad | $p99 | $mx | $same |" >> "$REPORT"
  if [ "$result" != ok ]; then
    failed=1
    log "stopping: $step failed (the cluster may be broken; see $OUT/cluster.log)"
    break
  fi
done

status=$(stop_load)
verify=$(grep '^verify:' "$OUT/load.log" || echo "verify: no result")
log "load stopped: $verify"
[ "$status" = 0 ] || failed=1
{
  echo
  echo "Load: $(grep '^measured' "$OUT/load.log" || true)"
  echo
  echo '```'
  sed -n '/^ *p50/,/^sessions/p' "$OUT/load.log"
  echo '```'
  echo
  echo "Read-back: $verify"
} >> "$REPORT"

if [ -n "$QUORUM_LOSS" ] && [ "$failed" = 0 ]; then
  # Two of three voters die for good: no commits are possible, and with state in memory the
  # data is gone (D1). The runbook's recovery: recreate the cluster.
  t0=$(date +%s)
  l=$(leader); f=$(follower)
  log "quorum loss: $l and $f die for good"
  docker kill "$(container "$l")" "$(container "$f")" >/dev/null
  if healthy 3 "$NODES" 10 >/dev/null 2>&1; then
    log "quorum loss: the cluster still claims to be healthy"; failed=1
  fi
  log "quorum loss: recreating the cluster (the runbook's procedure)"
  compose down -t 1 n1 n2 n3 >/dev/null 2>&1 || compose rm -fs n1 n2 n3 >/dev/null 2>&1
  compose up -d n1 n2 n3 >/dev/null 2>&1
  if recovery=$(healthy 3 "$NODES" 180); then
    LOAD_ARGS="--rate $RATE --duration 10" start_load
    status=$(stop_load)
    echo "| quorum-loss (recreate) | $([ "$status" = 0 ] && echo ok || echo FAILED) | $(( $(date +%s) - t0 )) | | | | | | | |" >> "$REPORT"
    [ "$status" = 0 ] || failed=1
  else
    echo "| quorum-loss (recreate) | FAILED | - | | | | | | | |" >> "$REPORT"; failed=1
  fi
fi

echo >> "$REPORT"
echo "Result: $([ "$failed" = 0 ] && echo PASSED || echo FAILED)" >> "$REPORT"
cat "$REPORT"
exit $failed
