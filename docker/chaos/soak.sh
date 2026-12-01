#!/usr/bin/env bash
# A single-host soak (docs/RUNBOOKS.md): a three-node cluster in Docker under steady open-loop
# load, with a fault every few minutes, while every node's metrics (heap, live data after GC,
# GC pauses, threads, open files, client connections, sessions, log size) are sampled to a CSV.
# At the end: replicas must be identical, no acknowledged write may be lost, and no bounded
# metric may drift upward over any process's life; nor may write latency.
#
#   docker/chaos/soak.sh                          # 10 minutes
#   docker/chaos/soak.sh --duration 72h --fault-every 600 --rate 5000
#
# Options: --duration (seconds, or with an m or h suffix; 600), --rate N (2000), --fault-every S
# (120; 0 for none; none in the last interval, so the run ends at rest), --faults LIST (pause-leader,partition-leader,kill-follower, taken in turn),
# --sample-every S (5), --compact-every N, --keep, --out DIR. SKIP_BUILD=1 reuses the images.
# Results go to docker/chaos/out/soak-TIME/ (report.txt, metrics.csv, load.csv, events.log, ...).
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
DURATION=600
RATE=2000
FAULT_EVERY=120
FAULTS=pause-leader,partition-leader,kill-follower
SAMPLE_EVERY=5
OUT=
while [ $# -gt 0 ]; do
  case "$1" in
    --duration) DURATION=$2; shift 2 ;;
    --rate) RATE=$2; shift 2 ;;
    --fault-every) FAULT_EVERY=$2; shift 2 ;;
    --faults) FAULTS=$2; shift 2 ;;
    --sample-every) SAMPLE_EVERY=$2; shift 2 ;;
    --compact-every) export COMPACTION_EVERY=$2; shift 2 ;;
    --keep) export KEEP=1; shift ;;
    --out) OUT=$2; shift 2 ;;
    *) echo "unknown option $1 (see the comment at the top of $0)" >&2; exit 2 ;;
  esac
done
case "$DURATION" in
  *h) DURATION=$(( ${DURATION%h} * 3600 )) ;;
  *m) DURATION=$(( ${DURATION%m} * 60 )) ;;
esac
OUT=${OUT:-$ROOT/docker/chaos/out/soak-$(date +%Y%m%dT%H%M%S)}
mkdir -p "$OUT"
OUT=$(cd "$OUT" && pwd)
# shellcheck source=lib.sh
. "$ROOT/docker/chaos/lib.sh"
export LOAD_ARGS="--rate $RATE ${LOAD_EXTRA:-}"
REPORT=$OUT/report.txt

# Write latency over time: the median per-second p99 over the first and the last quarter of the
# run, leaving out seconds with errors (faults). Growth means a leak or a slowdown.
latency_drift() {
  local all=$OUT/write-p99.txt n q first last
  awk -F, 'NR > 1 && $15 == 0 && $9 == 0 { print $7 }' "$OUT/load.csv" > "$all"
  n=$(wc -l < "$all"); q=$(( n / 4 ))
  if [ "$q" -lt 5 ]; then echo "write latency: too few seconds to judge"; return 0; fi
  first=$(head -n "$q" "$all" | sort -n | sed -n "$(( q / 2 + 1 ))p")
  last=$(tail -n "$q" "$all" | sort -n | sed -n "$(( q / 2 + 1 ))p")
  if awk -v f="$first" -v l="$last" 'BEGIN { exit !(l > f * 2 + 1) }'; then
    echo "write p99, median second: $first ms in the first quarter, $last ms in the last  DRIFT"
    return 1
  fi
  echo "write p99, median second: $first ms in the first quarter, $last ms in the last"
}
failed=0
trap cluster_down EXIT

build
cluster_up
start_load
rm -f "$OUT/stop-sampler"
compose exec -d tools soak-metrics sample --nodes n1:7002,n2:7002,n3:7002 --csv /out/metrics.csv \
  --interval "$SAMPLE_EVERY" --stop-file /out/stop-sampler
log "soaking for $DURATION s at $RATE requests/s, a fault every $FAULT_EVERY s ($FAULTS)"

start=$(date +%s)
end=$(( start + DURATION ))
faults=(${FAULTS//,/ })
next_fault=$(( start + FAULT_EVERY ))
i=0
while [ "$(date +%s)" -lt "$end" ]; do
  # No fault in the last interval: the run ends at rest, so the end of every process's life
  # shows steady state, not the aftermath of a fault (thread pools grown for a retry burst
  # take a minute to shrink back).
  if [ "$FAULT_EVERY" -gt 0 ] && [ "$(date +%s)" -ge "$next_fault" ] \
      && [ $(( $(date +%s) + FAULT_EVERY )) -lt "$end" ]; then
    f=${faults[$(( i % ${#faults[@]} ))]}
    i=$(( i + 1 ))
    if recovery=$(fault_"${f//-/_}"); then
      log "$f: healthy after $recovery s"
    else
      log "$f: the cluster did not recover"
      failed=1
      break
    fi
    next_fault=$(( $(date +%s) + FAULT_EVERY ))
  fi
  sleep 5
done

if [ "$failed" = 0 ]; then
  converged && same=yes || { same=NO; failed=1; }
else
  same="not checked"
fi
touch "$OUT/stop-sampler"
status=$(stop_load)
[ "$status" = 0 ] || failed=1
sleep "$SAMPLE_EVERY"

{
  echo "Soak $(date '+%Y-%m-%d %H:%M'): $(( $(date +%s) - start )) s at $RATE requests/s, faults every $FAULT_EVERY s ($FAULTS)"
  echo
  echo "Faults:"
  grep -E ': healthy after|did not recover' "$OUT/events.log" | sed 's/^/  /' || echo "  none"
  echo
  echo "Load: $(grep '^measured' "$OUT/load.log" || true)"
  sed -n '/^ *p50/,/^sessions/p' "$OUT/load.log"
  grep '^verify:' "$OUT/load.log" || echo "verify: no result"
  echo "Replicas identical at the end: $same"
  echo
  latency_drift || failed=1
  echo
  echo "Node metrics (first quarter of each process's life -> last quarter):"
  tools soak-metrics report --csv /out/metrics.csv || failed=1
  echo
  echo "Result: $([ "$failed" = 0 ] && echo PASSED || echo FAILED)"
} > "$REPORT" 2>&1
grep -q '^Result: PASSED' "$REPORT" || failed=1
cat "$REPORT"
exit $failed
