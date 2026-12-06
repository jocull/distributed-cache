#!/usr/bin/env bash
#
# bin/demo3nodes.sh — REMOTE-CLIENT-D stage 4: the human-facing proof (§5.4).
#
# Real OS processes, real loopback ports, real one-shot client invocations:
#   1. build + classpath (mvn -o -B compile; dependency:build-classpath, six-jar fallback)
#   2. start 3 NodeMain processes, wait for readiness (first `put` ≤ 20 s)
#   3. client journey: put/get byte-compared, expire + 2.5 s → absent, delete → absent
#   4. failover: identify the leader (log line `state=LEADER`), kill it,
#      a polled `put after-failover` succeeds within 20 s and reads back
#   5. bench --duration 10 --rate 50 --mix 6:2:1:1 --seed 42 → report line
#   6. teardown in reverse order; ports released (get fails); PASS (6/6 steps)
#
# Every step has a bounded wait and a loud PASS/FAIL line; any failure exits non-zero
# with the failing step named. All node/client logs land under out/demo-<timestamp>/.
#
# Override the port base (default 9101 → nodes :9101/:9102/:9103) with PORT_BASE=…

set -euo pipefail
cd "$(dirname "$0")/.."

command -v java >/dev/null 2>&1 || { echo "FAIL: java not found on PATH" >&2; exit 1; }
command -v mvn  >/dev/null 2>&1 || { echo "FAIL: mvn not found on PATH"  >&2; exit 1; }

PORT_BASE="${PORT_BASE:-9101}"
P1="$PORT_BASE"
P2="$((PORT_BASE + 1))"
P3="$((PORT_BASE + 2))"
SERVERS="127.0.0.1:$P1,127.0.0.1:$P2,127.0.0.1:$P3"

DIR="out/demo-$(date +%Y%m%d-%H%M%S)"
mkdir -p "$DIR"

STEPS=0
fail_step() {
  echo "FAIL: $1" >&2
  echo "FAIL (steps passed: $STEPS/6)" >&2
  exit 1
}
pass_step() {
  STEPS=$((STEPS + 1))
  echo "PASS: $1"
}

# Every node we start; the EXIT trap guarantees none survives a script failure.
stop_all_nodes() {
  local port
  for port in "$P3" "$P2" "$P1"; do
    local pidfile="$DIR/node-$port.pid"
    if [ -f "$pidfile" ] && kill -0 "$(cat "$pidfile")" 2>/dev/null; then
      kill "$(cat "$pidfile")" 2>/dev/null || true
    fi
  done
}
trap stop_all_nodes EXIT

# Run one one-shot ClientMain invocation; the outcome is RC (0/1/2/3), captured
# under $DIR/<tag>.{out,err}. Never trips `set -e` — expected non-zero exits
# (absent key = 3, verb failure = 1) are data, not script errors.
client() {
  local tag="$1"
  shift
  local rc=0
  java -cp "$CP" com.github.jocull.raftcache.ClientMain --servers "$SERVERS" "$@" \
    >"$DIR/$tag.out" 2>"$DIR/$tag.err" || rc=$?
  RC=$rc
}

# ---------------------------------------------------------------------------
# Step 1 — build + classpath
# ---------------------------------------------------------------------------
echo "step 1/6: mvn -o -B compile + classpath"
if ! mvn -o -B compile >"$DIR/mvn-compile.log" 2>&1; then
  tail -n 20 "$DIR/mvn-compile.log" >&2
  fail_step "mvn -o -B compile (see $DIR/mvn-compile.log)"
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
  # §5.1 fallback: the complete src/main runtime closure, hardcoded.
  echo "note: dependency:build-classpath unavailable — using the §5.1 six-jar closure" >&2
  DEPS="$HOME/.m2/repository/ch/qos/logback/logback-classic/1.2.3/logback-classic-1.2.3.jar"
  DEPS="$DEPS:$HOME/.m2/repository/ch/qos/logback/logback-core/1.2.3/logback-core-1.2.3.jar"
  DEPS="$DEPS:$HOME/.m2/repository/org/slf4j/slf4j-api/1.7.30/slf4j-api-1.7.30.jar"
  DEPS="$DEPS:$HOME/.m2/repository/org/apache/commons/commons-lang3/3.12.0/commons-lang3-3.12.0.jar"
  DEPS="$DEPS:$HOME/.m2/repository/com/google/protobuf/protobuf-java/4.35.0/protobuf-java-4.35.0.jar"
  DEPS="$DEPS:$HOME/.m2/repository/commons-codec/commons-codec/1.15/commons-codec-1.15.jar"
fi
CP="raftcache-core/target/classes:raftcache-client/target/classes:raftcache-server/target/classes:raftcache-cli/target/classes:$DEPS"
pass_step "build + classpath"

# ---------------------------------------------------------------------------
# Step 2 — start 3 NodeMains; readiness = first put ≤ 20 s
# ---------------------------------------------------------------------------
echo "step 2/6: starting nodes :$P1 :$P2 :$P3"
start_node() {
  local port="$1" peers="$2"
  java -cp "$CP" com.github.jocull.raftcache.NodeMain \
    --port "$port" --peers "$peers" --id "node-$port" \
    >"$DIR/node-$port.log" 2>&1 &
  echo "$!" >"$DIR/node-$port.pid"
}
start_node "$P1" "127.0.0.1:$P2,127.0.0.1:$P3"
start_node "$P2" "127.0.0.1:$P1,127.0.0.1:$P3"
start_node "$P3" "127.0.0.1:$P1,127.0.0.1:$P2"

readiness_deadline=$((SECONDS + 20))
while :; do
  client readiness put readiness ping
  if [ "$RC" -eq 0 ]; then
    break
  fi
  if [ "$SECONDS" -ge "$readiness_deadline" ]; then
    for port in "$P1" "$P2" "$P3"; do
      echo "--- node-$port.log (tail) ---" >&2
      tail -n 15 "$DIR/node-$port.log" >&2 || true
    done
    fail_step "cluster not ready within 20 s (readiness put exit $RC)"
  fi
  sleep 0.5
done
pass_step "3 nodes up, first write accepted"

# ---------------------------------------------------------------------------
# Step 3 — client journey (byte-compared get, expire→absent, delete→absent)
# ---------------------------------------------------------------------------
echo "step 3/6: client journey"
GREETING='hello over the wire'

client put-greeting put greeting "$GREETING"
[ "$RC" -eq 0 ] || fail_step "put greeting (exit $RC; see $DIR/put-greeting.err)"

client get-greeting get greeting
[ "$RC" -eq 0 ] || fail_step "get greeting (exit $RC; see $DIR/get-greeting.err)"
line="$(grep '^value:' "$DIR/get-greeting.out" | tail -n 1)"
[ -n "$line" ] || fail_step "get greeting: no value line in $DIR/get-greeting.out"
payload="${line#value:}"
payload="${payload#	}"
printf '%s' "$GREETING" >"$DIR/expected.bin"
printf '%s' "$payload" >"$DIR/actual.bin"
cmp -s "$DIR/expected.bin" "$DIR/actual.bin" \
  || fail_step "get greeting: payload does not byte-compare to the put literal"

client put-session put session "session-token-$(date +%s)"
[ "$RC" -eq 0 ] || fail_step "put session (exit $RC)"

client expire-session expire session PT2S
[ "$RC" -eq 0 ] || fail_step "expire session PT2S (exit $RC)"

sleep 2.5
client get-session-expired get session
[ "$RC" -eq 3 ] || fail_step "get session after TTL must be exit 3, was $RC"

client delete-greeting delete greeting
[ "$RC" -eq 0 ] || fail_step "delete greeting (exit $RC)"

client get-greeting-deleted get greeting
[ "$RC" -eq 3 ] || fail_step "get greeting after delete must be exit 3, was $RC"
pass_step "client journey (put/get byte-equal, expire→absent, delete→absent)"

# ---------------------------------------------------------------------------
# Step 4 — failover through the leader
# ---------------------------------------------------------------------------
echo "step 4/6: failover"
find_leader_port() {
  local port
  for port in "$P1" "$P2" "$P3"; do
    # the settle-time report names it, and a later winner logs the transition
    if grep -Eq 'node up:.*state=LEADER|Became leader of term' "$DIR/node-$port.log" 2>/dev/null; then
      echo "$port"
      return 0
    fi
  done
  return 1
}
leader_deadline=$((SECONDS + 20))
LEADER=""
while :; do
  if LEADER="$(find_leader_port)"; then
    break
  fi
  if [ "$SECONDS" -ge "$leader_deadline" ]; then
    fail_step "no leader identified within 20 s"
  fi
  sleep 0.5
done
echo "leader is node-$LEADER (pid $(cat "$DIR/node-$LEADER.pid"))"
kill "$(cat "$DIR/node-$LEADER.pid")"

put_deadline=$((SECONDS + 20))
while :; do
  client put-after-failover put after-failover "written by the surviving quorum"
  if [ "$RC" -eq 0 ]; then
    break
  fi
  if [ "$SECONDS" -ge "$put_deadline" ]; then
    fail_step "put after-failover never succeeded within 20 s (last exit $RC)"
  fi
  # the first attempt may hit the dead leader's cached address (D4 retry contract)
  sleep 0.5
done
client get-after-failover get after-failover
[ "$RC" -eq 0 ] || fail_step "get after-failover (exit $RC; see $DIR/get-after-failover.err)"
pass_step "failover: leader killed, surviving quorum accepts + serves writes"

# ---------------------------------------------------------------------------
# Step 5 — bench
# ---------------------------------------------------------------------------
echo "step 5/6: bench --duration 10 --rate 50 --mix 6:2:1:1 --seed 42"
client bench bench --duration 10 --rate 50 --mix 6:2:1:1 --seed 42
[ "$RC" -eq 0 ] || fail_step "bench (exit $RC; see $DIR/bench.err)"
grep -q 'BenchReport' "$DIR/bench.out" || fail_step "bench: no BenchReport line in $DIR/bench.out"
report_line="$(grep 'BenchReport' "$DIR/bench.out" | tail -n 1)"
echo "report: $report_line"
pass_step "bench completed, report printed"

# ---------------------------------------------------------------------------
# Step 6 — teardown in reverse order; ports released
# ---------------------------------------------------------------------------
echo "step 6/6: teardown"
for port in "$P3" "$P2" "$P1"; do
  pidfile="$DIR/node-$port.pid"
  if [ -f "$pidfile" ] && kill -0 "$(cat "$pidfile")" 2>/dev/null; then
    kill "$(cat "$pidfile")"
    echo "stopped node-$port (pid $(cat "$pidfile"))"
  fi
done
sleep 1
client get-after-teardown get greeting
# nothing answers anymore: the verb fails (connection refused on every bootstrap)
[ "$RC" -eq 1 ] || fail_step "after teardown get must fail fast (exit 1), was $RC"
echo "ports released (client exit $RC against all dead bootstrap ports)"
pass_step "teardown, ports released"

echo "PASS (6/6 steps)"
echo "logs: $DIR/"
