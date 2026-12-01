# Jepsen test

An independent check of raftcache's consistency (docs/PLAN.md H10), with
[Jepsen](https://jepsen.io) in Docker (D8): five DB nodes and a control node.

- **Workload:** a linearizable compare-and-set register per key (reads, writes, and
  compare-and-set built from a linearizable read and a version-conditional put), checked with
  Knossos. Clients use the gRPC stubs generated from `raftcache-proto`, plaintext.
- **Nemesis**, one fault at a time, each healed before the next: random network halves
  (iptables), `kill -9` and restart (the restarted process is a new incarnation that must
  replace the old), SIGSTOP/SIGCONT pauses, a node leaving (SIGTERM) and rejoining, and a node's
  wall clock jumping an hour to a day either way (libfaketime's multi-threaded variant; the
  single-threaded one disturbs the JVM's timed waits and Raft's timing with them).

Run it:

```sh
raftcache-jepsen/run.sh                         # 180 s; results in docker/store/latest
raftcache-jepsen/run.sh --time-limit 600
raftcache-jepsen/run.sh --compact-every 20     # snapshot every 20 entries: compaction and snapshot installs under every fault
raftcache-jepsen/run.sh --mutation IGNORE_VERSION_CHECK   # a reintroduced bug: must fail
mvn -Pjepsen verify                             # the same, from Maven
```

Each node's log, its final `/metrics` (transport drops and rejections, elections, compactions)
and `raftcache status` are saved under `docker/store/latest/nN/`.

Don't rebuild `raftcache-server` while a run is going: the nodes run the jar from
`raftcache-server/target`, and replacing it under running JVMs invalidates the run.

On a network that intercepts TLS, set `EXTRA_CA_CERT` to the interceptor's CA certificate (PEM)
so the control node can download Jepsen. The exit status is 0 only when Jepsen finds the
history valid.
