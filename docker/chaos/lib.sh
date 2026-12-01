# Shared by gameday.sh and soak.sh: the cluster, the load, faults, and checks. Sourced, not run.
# Expects ROOT (the repository) and OUT (an absolute directory for this run's files).

PROJECT=raftcache-chaos
NETWORK=${PROJECT}_default
NODES=n1:7001,n2:7001,n3:7001
export CHAOS_OUT=$OUT

compose() { docker compose -p "$PROJECT" -f "$ROOT/docker/compose.yaml" -f "$ROOT/docker/chaos/compose.yaml" "$@"; }

log() { printf '%s %s\n' "$(date +%H:%M:%S)" "$*" | tee -a "$OUT/events.log" >&2; }

die() { log "ABORT: $*"; exit 1; }

# Builds the server and tools images (skipped with SKIP_BUILD=1) and makes certificates once.
build() {
  if [ -z "${SKIP_BUILD:-}" ]; then
    log "building the server and tools images"
    (cd "$ROOT" && mvn -q -B -ntp package -DskipTests -pl raftcache-server,raftcache-bench -am) || die "maven build failed"
    docker build -q -f "$ROOT/docker/Dockerfile" -t raftcache:dev "$ROOT/raftcache-server/target" >/dev/null
    docker build -q -f "$ROOT/docker/tools.Dockerfile" -t raftcache-tools:dev "$ROOT/raftcache-bench/target" >/dev/null
  fi
  [ -f "$ROOT/docker/certs/ca.pem" ] || (cd "$ROOT" && docker/dev-ca.sh)
}

# A fresh three-node cluster and the tools container.
cluster_up() {
  compose down -v -t 1 >/dev/null 2>&1 || true
  log "starting n1, n2, n3 (compaction every ${COMPACTION_EVERY:-10000} entries)"
  compose up -d --quiet-pull n1 n2 n3 tools >/dev/null 2>&1 || die "compose up failed"
  healthy 3 "$NODES" 180 >/dev/null || die "the cluster never formed"
}

cluster_down() {
  compose logs --no-color --timestamps > "$OUT/cluster.log" 2>&1 || true
  if [ -z "${KEEP:-}" ]; then
    compose --profile load --profile extra down -v -t 1 >/dev/null 2>&1 || true
  else
    log "leaving the cluster running (project $PROJECT)"
  fi
}

# The open-loop load: runs until stop_load. LOAD_ARGS adds options (rate, keys, value size).
start_load() {
  rm -f "$OUT/hold" "$OUT/stop"
  log "starting load: ${LOAD_ARGS:-}"
  LOAD_ARGS="${LOAD_ARGS:-}" compose --profile load up -d load >/dev/null 2>&1 || die "load didn't start"
  local i
  for i in $(seq 1 30); do
    [ "$( (wc -l < "$OUT/load.csv") 2>/dev/null || echo 0)" -ge 3 ] && return 0
    sleep 1
  done
  die "the load generator wrote no data"
}

# Ends the load and prints its exit status: 0 only if no acknowledged write was lost.
stop_load() {
  touch "$OUT/stop"
  local id status
  id=$(compose --profile load ps -aq load)
  status=$(docker wait "$id")
  compose --profile load logs --no-color --no-log-prefix load > "$OUT/load.log" 2>&1
  echo "$status"
}

tools() { compose exec -T tools "$@"; }

probe() { tools probe "$@" --tls /certs/ca.pem /certs/admin.pem /certs/admin-key.pem; }

# healthy VOTERS NODES [TIMEOUT_S]: waits for a healthy cluster; prints the seconds it took.
healthy() {
  local out
  if out=$(probe healthy --voters "$1" --nodes "$2" --timeout "${3:-120}"); then
    echo "$out" | sed -n 's/healthy after \(.*\) s/\1/p'
  else
    log "$out"
    return 1
  fi
}

leader() {
  local i name
  for i in $(seq 1 60); do
    if name=$(probe leader --nodes "$NODES" 2>/dev/null); then
      echo "$name"
      return 0
    fi
    sleep 0.5
  done
  die "no leader after 30 s"
}

# A voter that isn't the leader.
follower() {
  local l n
  l=$(leader)
  for n in n1 n2 n3; do
    [ "$n" != "$l" ] && { echo "$n"; return; }
  done
}

container() { compose ps -aq "$1"; }

# NODES without one node.
nodes_without() { echo "$NODES" | tr ',' '\n' | grep -v "^$1:" | paste -sd, -; }

# Holds the load, checks every replica holds identical state, then releases the load.
converged() {
  touch "$OUT/hold"
  sleep 2 # requests in flight finish
  local out status=0
  out=$(probe converged --nodes "${1:-$NODES}" --timeout 30) || status=$?
  rm -f "$OUT/hold"
  echo "$out" >> "$OUT/events.log"
  return $status
}

# window FROM TO: what the load saw between two epoch seconds (held seconds excluded), as
# "ops errors unknown error_seconds worst_write_p99_ms max_ms".
window() {
  awk -F, -v a="$1" -v b="$2" 'NR > 1 && $1 >= a && $1 <= b && $15 == 0 {
      ops += $2 + $5; err += $9; unk += $11; if ($9 > 0) bad++
      if ($7 > p99) p99 = $7; if ($8 > mx) mx = $8
    } END { printf "%d %d %d %d %.1f %.1f\n", ops, err, unk, bad, p99, mx }' "$OUT/load.csv"
}

# --- faults: each injects one, heals it, and prints the seconds until the cluster was healthy
# again (counted from the heal, for faults that last a while).

fault_kill_leader() {
  local l; l=$(leader)
  log "kill -9 the leader, $l (Docker restarts it as a new incarnation)"
  compose exec -T "$l" pkill -9 java || true
  healthy 3 "$NODES"
}

fault_kill_follower() {
  local f; f=$(follower)
  log "kill -9 a follower, $f (Docker restarts it as a new incarnation)"
  compose exec -T "$f" pkill -9 java || true
  healthy 3 "$NODES"
}

fault_partition_leader() {
  local l; l=$(leader)
  log "partition the leader, $l, from everyone for ${FAULT_S:-15} s"
  docker network disconnect "$NETWORK" "$(container "$l")"
  sleep "${FAULT_S:-15}"
  docker network connect --alias "$l" "$NETWORK" "$(container "$l")"
  log "healed the partition"
  healthy 3 "$NODES"
}

fault_pause_leader() {
  local l; l=$(leader)
  log "pause the leader, $l (SIGSTOP), for ${FAULT_S:-15} s"
  docker pause "$(container "$l")" >/dev/null
  sleep "${FAULT_S:-15}"
  docker unpause "$(container "$l")" >/dev/null
  log "resumed $l"
  healthy 3 "$NODES"
}

fault_rolling_restart() {
  local n start; start=$(date +%s)
  for n in n1 n2 n3; do
    log "rolling restart: stop $n (it leaves), start it (it joins as a new member)"
    compose stop -t 45 "$n" >/dev/null 2>&1
    healthy 2 "$(nodes_without "$n")" >/dev/null || return 1
    compose start "$n" >/dev/null 2>&1
    healthy 3 "$NODES" >/dev/null || return 1
  done
  echo $(( $(date +%s) - start ))
}

fault_leave_rejoin() {
  local f; f=$(follower)
  log "$f leaves through the admin API, then starts again"
  compose exec -T "$f" raftcache leave >/dev/null
  docker wait "$(container "$f")" >/dev/null
  healthy 2 "$(nodes_without "$f")" >/dev/null || return 1
  compose start "$f" >/dev/null 2>&1
  healthy 3 "$NODES"
}

fault_scale_out_in() {
  log "n4 joins (four voters), then leaves (SIGTERM)"
  compose --profile extra up -d n4 >/dev/null 2>&1
  healthy 4 "$NODES,n4:7001" >/dev/null || return 1
  compose --profile extra stop -t 45 n4 >/dev/null 2>&1
  healthy 3 "$NODES"
}

fault_remove_dead() {
  local f id l; f=$(follower); l=$(leader)
  id=$(probe member-id "$f" --nodes "$NODES")
  log "$f ($id) dies for good (docker kill: no restart); remove it by hand, then add a new $f"
  docker kill "$(container "$f")" >/dev/null
  sleep 3
  compose exec -T "$l" raftcache remove "$id" >/dev/null || return 1
  healthy 2 "$(nodes_without "$f")" >/dev/null || return 1
  compose start "$f" >/dev/null 2>&1
  healthy 3 "$NODES"
}

fault_overload() {
  log "overload: a second client offers ${OVERLOAD_RATE:-30000}/s for 15 s"
  tools load --seeds "$NODES" --tls /certs/ca.pem --rate "${OVERLOAD_RATE:-30000}" --duration 15 --warmup 0 \
    --max-in-flight 50000 --max-sessions 64 > "$OUT/overload.log" 2>&1 || true
  healthy 3 "$NODES"
}
