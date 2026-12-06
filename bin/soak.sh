#!/usr/bin/env bash
#
# bin/soak.sh — HARDENING-PLAN.md :212–237: the long-duration hardening run.
#
# The in-suite tests are capped by @Timeout (~300 s) by design; long runs go through
# ClientMain bench (no timeout, the human path). This script is the missing soak:
#   1. N nodes (default 3, -Xmx$XMX each, XMX default 512m) on PORT_BASE (default 9501),
#      logs under out/soak-<timestamp>/node-<port>.log (+ node-<port>.gc.log)
#   2. readiness: the first put resolves within 30 s
#   3. ClientMain bench --duration $DUR --rate 200 --mix 6:2:1:1 --seed 42
#      --threads 4 --keyspace 4096   (DUR default 1800; KEYSPACE=1 = the hammer path)
#   4. a background sampler every 10 s appends one line to samples.txt:
#      t=<s>s pid<port>=rss<kB>/hwm<kB> … avail=<MB>
#   5. CHAOS=1 (optional): at t/2 a random NON-leader is kill -9'd and the event is
#      recorded in chaos.log (the leader survives; the surviving quorum must absorb it)
#   6. teardown; the BenchReport line is printed; exit 0 iff
#      abandoned=0 rawViolations=0 and the readiness/bench clients exited 0
#
# Everything lands under out/soak-<timestamp>/: node logs, bench.out/err, samples.txt,
# chaos.log — the triage inputs per the plan's artifact map.
#
# Example (foreground, 30 min, 5 nodes):
#   PORT_BASE=9501 DUR=1800 N=5 bash bin/soak.sh
# Single-key hammer path:
#   PORT_BASE=9501 DUR=600 KEYSPACE=1 bash bin/soak.sh

set -euo pipefail
cd "$(dirname "$0")/.."

PORT_BASE="${PORT_BASE:-9501}"
N="${N:-3}"
DUR="${DUR:-1800}"
CHAOS="${CHAOS:-0}"
KEYSPACE="${KEYSPACE:-4096}"
RATE=200
THREADS=4
SEED=42
# Per-node max heap. 2026-12-03 soak: the 4096-key working set peaks at ~123 MB with
# 0 humongous allocations and 0 Full GC, so a tight heap is a *real* memory bound --
# a leak (the RC8 "log grows unbounded" class) can't hide behind spare heap and
# surfaces as GC pressure / OOM on the small keyset. 512m ~ 4x the observed working
# set. Dial lower (XMX=256m) for a stricter tripwire, higher for headroom.
XMX="${XMX:-512m}"

command -v java >/dev/null 2>&1 || { echo "FAIL: java not found" >&2; exit 1; }
[ "$N" -ge 2 ] || { echo "FAIL: N must be >= 2 (raft quorum), was $N" >&2; exit 1; }
case "$DUR" in (*[!0-9]*|'') echo "FAIL: DUR must be a positive integer seconds, was '$DUR'" >&2; exit 1;; esac

PORTS=()
for ((i = 0; i < N; i++)); do
  PORTS+=("$((PORT_BASE + i))")
done
SERVERS="127.0.0.1:${PORTS[0]}"
for ((i = 1; i < N; i++)); do
  SERVERS="$SERVERS,127.0.0.1:${PORTS[i]}"
done

DIR="out/soak-$(date +%Y%m%d-%H%M%S)"
mkdir -p "$DIR"
echo "soak: N=$N ports=${PORTS[*]} DUR=${DUR}s CHAOS=$CHAOS KEYSPACE=$KEYSPACE logs=$DIR"

# Epoch-based clock, not $SECONDS-based: a background subshell re-anchors SECONDS at its own
# birth (bash counts SECONDS per shell), so a SECONDS-based now() would print negative or
# wrong t= values inside the sampler and chaos subshells. date +%s is the same clock in all.
T_EPOCH="$(date +%s)"
now() { echo $(( $(date +%s) - T_EPOCH )); }

fail() {
  local msg="$1"
  echo "FAIL (t=$(now)s): $msg" >&2
  local port
  for port in "${PORTS[@]}"; do
    [ -f "$DIR/node-$port.log" ] || continue
    echo "--- node-$port.log (tail) ---" >&2
    tail -n 15 "$DIR/node-$port.log" >&2 || true
  done
  exit 1
}

# ---------------------------------------------------------------------------
# Build + classpath (the demo's step-1 conventions, the §5.1 six-jar fallback)
# ---------------------------------------------------------------------------
echo "build: mvn -o -B compile + classpath"
if ! mvn -o -B compile >"$DIR/mvn-compile.log" 2>&1; then
  tail -n 20 "$DIR/mvn-compile.log" >&2
  fail "mvn -o -B compile (see $DIR/mvn-compile.log)"
fi
DEPS=""
if mvn -o -B dependency:build-classpath -Dmdep.outputFile=target/cp.txt \
     -pl raftcache-core,raftcache-client,raftcache-server >"$DIR/mvn-cp.log" 2>&1 \
   && [ -s raftcache-core/target/cp.txt ] \
   && [ -s raftcache-client/target/cp.txt ] \
   && [ -s raftcache-server/target/cp.txt ]; then
  for m in raftcache-core raftcache-client raftcache-server; do
    DEPS="${DEPS:+$DEPS:}$(cat "$m/target/cp.txt")"
  done
else
  echo "note: dependency:build-classpath unavailable — using the §5.1 six-jar closure" >&2
  DEPS="$HOME/.m2/repository/ch/qos/logback/logback-classic/1.2.3/logback-classic-1.2.3.jar"
  DEPS="$DEPS:$HOME/.m2/repository/ch/qos/logback/logback-core/1.2.3/logback-core-1.2.3.jar"
  DEPS="$DEPS:$HOME/.m2/repository/org/slf4j/slf4j-api/1.7.30/slf4j-api-1.7.30.jar"
  DEPS="$DEPS:$HOME/.m2/repository/org/apache/commons/commons-lang3/3.12.0/commons-lang3-3.12.0.jar"
  DEPS="$DEPS:$HOME/.m2/repository/com/google/protobuf/protobuf-java/4.35.0/protobuf-java-4.35.0.jar"
  DEPS="$DEPS:$HOME/.m2/repository/commons-codec/commons-codec/1.15/commons-codec-1.15.jar"
fi
CP="raftcache-core/target/classes:raftcache-client/target/classes:raftcache-server/target/classes:raftcache-cli/target/classes:$DEPS"

# ---------------------------------------------------------------------------
# Nodes: N NodeMains, -Xmx$XMX each (default 512m), one log + pidfile per node
# ---------------------------------------------------------------------------
declare -a NODE_PIDS=()

stop_all_nodes() {
  local i
  for ((i = ${#NODE_PIDS[@]} - 1; i >= 0; i--)); do
    local pid="${NODE_PIDS[i]}"
    if kill -0 "$pid" 2>/dev/null; then
      kill "$pid" 2>/dev/null || true
    fi
  done
  # the sampler (if still going)
  [ -n "${SAMPLER_PID:-}" ] && kill "$SAMPLER_PID" 2>/dev/null || true
}
trap stop_all_nodes EXIT

start_node() {
  local port="$1"
  local peers=""
  local p
  for p in "${PORTS[@]}"; do
    [ "$p" = "$port" ] && continue
    peers+="${peers:+,}127.0.0.1:$p"
  done
  # -Xlog:gc: per-node GC log (node-<port>.gc.log) — 2026-12-03 174947 soak left a
  # 581 ms raft-thread stall on the leader with no way to attribute it (GC vs CPU);
  # the next run's gc.log will settle it.
  java -Xmx"$XMX" \
    -Xlog:gc:file="$DIR/node-$port.gc.log":time,level,tags:filecount=1,filesize=10m \
    -cp "$CP" com.github.jocull.raftcache.NodeMain \
    --port "$port" --peers "$peers" --id "node-$port" \
    >"$DIR/node-$port.log" 2>&1 &
  NODE_PIDS+=("$!")
  echo "$!" >"$DIR/node-$port.pid"
  echo "node-$port: pid $(tail -n 1 <<<"${NODE_PIDS[*]}")"
}
for p in "${PORTS[@]}"; do
  start_node "$p"
done
echo "started ${#PORTS[@]} nodes: ${PORTS[*]}"

# One one-shot ClientMain invocation; the outcome is RC (0 ok, 1 hard, 3 absent),
# captured under $DIR/<tag>.{out,err}. Never trips set -e — expected non-zero exits
# (the absent key = 3) are data, not script errors.
client() {
  local tag="$1"
  shift
  local rc=0
  java -cp "$CP" com.github.jocull.raftcache.ClientMain --servers "$SERVERS" "$@" \
    >"$DIR/$tag.out" 2>"$DIR/$tag.err" || rc=$?
  RC=$rc
}

# ---------------------------------------------------------------------------
# Readiness: the first put resolves within 30 s (a write needs a leader + a quorum)
# ---------------------------------------------------------------------------
READY_RC=1
deadline=$((SECONDS + 30))
while :; do
  client readiness put readiness ping
  READY_RC=$RC
  [ "$RC" -eq 0 ] && break
  if [ "$SECONDS" -ge "$deadline" ]; then
    fail "cluster not ready within 30 s (readiness put exit $RC)"
  fi
  sleep 0.5
done
echo "ready (t=$(now)s): first write accepted"

# ---------------------------------------------------------------------------
# Sampler (background): every 10 s one line → samples.txt
#   t=<s>s pid<port>=rss<kB>/hwm<kB> … avail=<MB>
# A dead node samples as pid<port>=dead — the churn is part of the data.
# ---------------------------------------------------------------------------
(
  while :; do
    line="t=$(now)s"
    for p in "${PORTS[@]}"; do
      pidfile="$DIR/node-$p.pid"
      if [ -f "$pidfile" ]; then
        pid="$(cat "$pidfile")"
        if [ -r "/proc/$pid/status" ]; then
          rss="$(awk '/^VmRSS/{print $2}' "/proc/$pid/status")"
          hwm="$(awk '/^VmHWM/{print $2}' "/proc/$pid/status")"
          line+=" pid$p=${rss}/${hwm}"
          continue
        fi
      fi
      line+=" pid$p=dead"
    done
    avail="$(awk '/^MemAvailable/{print int($2/1024)}' /proc/meminfo)"
    line+=" avail=${avail}MB"
    echo "$line" >>"$DIR/samples.txt"
    sleep 10
  done
) &
SAMPLER_PID=$!
echo "sampler: pid $SAMPLER_PID (samples.txt, every 10 s)"

# ---------------------------------------------------------------------------
# Optional mid-run chaos (CHAOS=1): at t/2 kill a random NON-leader, record it
# ---------------------------------------------------------------------------
if [ "$CHAOS" = "1" ]; then
  (
    sleep $((DUR / 2))
    echo "t=$(now)s chaos: window open - detecting current leader" >>"$DIR/chaos.log"
    # Current leader = the node with the HIGHEST "Became leader" term across the node
    # logs: terms only increase, and the current leader won the most recent election, so
    # its term is the highest the cluster has ever seen. A first-match grep over ports
    # used to win on a stale line (2026-12-03 soak: it chose 9501 on an old term-2 line
    # while 9502 held the real leadership at term 7). A tie at the top term is
    # impossible in correct Raft and would mean split-brain: skip the kill rather than
    # guess which side to keep.
    # RC9: a node whose log has NO "Became leader" line makes grep exit 1, and with the
    # inherited `set -euo pipefail` the failing substitution in the assignment below
    # errexit'd the WHOLE chaos subshell before the `[ -n ... ]` guard could run -- the
    # 2026-12-03 900 s run armed chaos and then silently died: no kill, no chaos.log.
    # `|| true` inside the substitution turns the empty match into a plain empty string.
    leader=""
    best_term=-1
    tied=0
    for p in "${PORTS[@]}"; do
      max_term="$(grep -o 'Became leader of term [0-9][0-9]*' "$DIR/node-$p.log" 2>/dev/null | sed 's/^.*term //' | sort -n | tail -n 1 || true)"
      [ -n "$max_term" ] || continue
      if [ "$max_term" -gt "$best_term" ]; then
        best_term=$max_term
        leader=$p
        tied=1
      elif [ "$max_term" -eq "$best_term" ]; then
        tied=$((tied + 1))
      fi
    done
    if [ "$tied" -gt 1 ]; then
      echo "t=$(now)s chaos: ambiguous leader (term $best_term claimed by more than one node) - skipping kill" >>"$DIR/chaos.log"
      echo "chaos: ambiguous leader at t=$(now)s - kill skipped (chaos.log)"
      exit 0
    fi
    candidates=()
    for p in "${PORTS[@]}"; do
      [ "$p" = "$leader" ] && continue
      candidates+=("$p")
    done
    [ ${#candidates[@]} -gt 0 ] || { echo "t=$(now)s chaos: no non-leader candidate (leader=$leader) - skipping kill" >>"$DIR/chaos.log"; echo "chaos: no non-leader candidate at t=$(now)s - kill skipped (chaos.log)"; exit 0; }
    victim="${candidates[$((RANDOM % ${#candidates[@]}))]}"
    vpidd="$(cat "$DIR/node-$victim.pid" 2>/dev/null || echo '?')"
    if [ "$vpidd" = "?" ]; then
      echo "t=$(now)s chaos: no pid file for node-$victim - skipping kill" >>"$DIR/chaos.log"
      echo "chaos: no pid file for node-$victim at t=$(now)s - kill skipped (chaos.log)"
      exit 0
    fi
    kill -9 "$vpidd" 2>/dev/null || true
    # Confirm the process is actually gone before recording the kill as fired: a failed
    # SIGKILL (or a stale pid) must not be logged as an absorbed event.
    confirmed=0
    for _ in 1 2 3 4 5 6 7 8 9 10; do
      if ! kill -0 "$vpidd" 2>/dev/null; then
        confirmed=1
        break
      fi
      sleep 0.5
    done
    if [ "$confirmed" -eq 1 ]; then
      echo "t=$(now)s chaos: KILLED non-leader node-$victim (pid $vpidd; leader was node-${leader:-unknown}) - confirmed dead" >>"$DIR/chaos.log"
      echo "chaos: node-$victim kill -9 at t=$(now)s (leader node-${leader:-unknown} survives) - confirmed dead"
    else
      echo "t=$(now)s chaos: kill -9 ISSUED for node-$victim (pid $vpidd) but the process was still alive after 5 s - anomaly" >>"$DIR/chaos.log"
      echo "chaos: WARNING node-$victim may still be alive (chaos.log)"
    fi
  ) &
  echo "t=$(now)s chaos: armed (one random non-leader kill at t=$((DUR / 2))s)" >>"$DIR/chaos.log"
  echo "chaos: armed (one random non-leader kill at t=$((DUR / 2))s)"
fi

# ---------------------------------------------------------------------------
# The bench (foreground — the soak itself)
# ---------------------------------------------------------------------------
echo "bench: --duration $DUR --rate $RATE --mix 6:2:1:1 --seed $SEED --threads $THREADS --keyspace $KEYSPACE"
client bench bench \
  --duration "$DUR" --rate "$RATE" --mix 6:2:1:1 --seed "$SEED" \
  --threads "$THREADS" --keyspace "$KEYSPACE"
BENCH_RC=$RC

# Stop the sampler; keep the samples file.
kill "$SAMPLER_PID" 2>/dev/null || true
wait "$SAMPLER_PID" 2>/dev/null || true

# ---------------------------------------------------------------------------
# Teardown (reverse order), then the verdict
# ---------------------------------------------------------------------------
echo "teardown"
for ((i = ${#NODE_PIDS[@]} - 1; i >= 0; i--)); do
  pid="${NODE_PIDS[i]}"
  if kill -0 "$pid" 2>/dev/null; then
    kill "$pid" 2>/dev/null || true
  fi
done
sleep 1

report_line="$(grep 'BenchReport' "$DIR/bench.out" 2>/dev/null | tail -n 1 || true)"
echo "report: ${report_line:-<no BenchReport line in $DIR/bench.out>}"

ABANDONED="$(sed -n 's/.*abandoned=\([0-9][0-9]*\).*/\1/p' <<<"$report_line" | head -n 1)"
RAWV="$(sed -n 's/.*rawViolations=\([0-9][0-9]*\).*/\1/p' <<<"$report_line" | head -n 1)"
CLOSS="$(sed -n 's/.*committedValueLoss=\([0-9][0-9]*\).*/\1/p' <<<"$report_line" | head -n 1)"

failures=()
[ "$READY_RC" -eq 0 ] || failures+=("readiness put rc=$READY_RC")
[ "$BENCH_RC" -eq 0 ] || failures+=("bench rc=$BENCH_RC")
if [ -z "${ABANDONED:-}" ] || [ -z "${RAWV:-}" ] || [ -z "${CLOSS:-}" ]; then
  failures+=("no parseable BenchReport (abandoned/rawViolations/committedValueLoss)")
else
  [ "$ABANDONED" -eq 0 ] || failures+=("abandoned=$ABANDONED (bar: 0)")
  [ "$RAWV" -eq 0 ] || failures+=("rawViolations=$RAWV (bar: 0)")
  [ "$CLOSS" -eq 0 ] || failures+=("committedValueLoss=$CLOSS (bar: 0)")
fi

if [ ${#failures[@]} -eq 0 ]; then
  echo "SOAK PASS (t=$(now)s): readiness ok, bench rc=0, abandoned=0 rawViolations=0 committedValueLoss=0"
  echo "logs: $DIR/  (samples.txt, chaos.log if CHAOS=1, node-<port>.log, bench.out/err)"
  exit 0
fi
for f in "${failures[@]}"; do
  echo "FAIL: $f" >&2
done
fail "soak verdict (logs: $DIR/)"
