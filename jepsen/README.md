# Jepsen test harness

A [Jepsen](https://github.com/jepsen-io/jepsen) suite that tests **RaftCache** for
**linearizability** on a live 5-node Docker cluster, under node kills and network
partitions. It reports the consistency verdict as the pass/fail gate, plus
informational throughput and latency numbers (no SLA).

The spec behind this harness is [`design/JEPSEN.md`](../design/JEPSEN.md).

## What it covers

Twenty-four suites make up the standard `all` battery, plus seven standalone
endurance/storm suites (each ~7 min to 75 min, deliberately kept out of
`all` — see `tests.clj` `long-suites`). All run over the same 5-node cluster
(`node1`–`node5`, quorum 3/5):

| suite             | shape                                    | faults injected                          |
|-------------------|------------------------------------------|------------------------------------------|
| `register`        | 1 key, concurrency 1, 10 ops             | none (baseline)                          |
| `register-multi`  | 5 keys, concurrency 10                   | occasional node kill/start               |
| `kill-leader`     | 5 keys, concurrency 10                   | repeated random-node kill/start          |
| `double-kill`     | 5 keys, concurrency 10                   | two nodes killed concurrently (quorum edge 3/5) |
| `churn`           | 5 keys, concurrency 10                   | six rapid kill/start flaps (1-2 s spacing) |
| `partition-halves`| 5 keys, concurrency 10                   | two 2 v 3 partition/heal cycles          |
| `partition-random`| 5 keys, concurrency 10                   | two single-node isolation/heal cycles    |
| `slow-node`       | 5 keys, concurrency 10                   | egress netem delay (200–400 ms) on a random node, heal, twice |
| `slow-node-long`  | 5 keys, concurrency 10, 100 ops/key      | twelve slow/heal cycles over a shuffled rotation (~96 s of delay) |
| `slow-node-jitter`| 5 keys, concurrency 10                   | delay+jitter (900±500 ms, 5% loss, egress) on each node once |
| `slow-node-bidir.`| 5 keys, concurrency 10                   | delay+jitter (900±500 ms, 5% loss, egress + ifb ingress) on each node once |
| `slow-pair`       | 5 keys, concurrency 10                   | constant egress delay on pairs of nodes at once |
| `slow-trio`       | 5 keys, concurrency 10                   | constant egress delay on trios at once (fast minority only) |
| `slow-pair-jitter`| 5 keys, concurrency 10                   | delay+jitter (900±500 ms, 5% loss, egress) on pairs at once |
| `slow-trio-bidir.`| 5 keys, concurrency 10                   | delay+jitter (900±500 ms, 5% loss, egress + ifb ingress) on trios at once |
| `slow-*-long`     | 5 keys, concurrency 10, ~20 ops/s, 180 s | twelve cycles of the multi-node shapes (time-driven) |
| `slow-trio-bidir-h15` | 5 keys, concurrency 10, ~20 ops/s, 180 s | four trio sets at 15 s holds (snapshot-catch-up probe) |
| `mixed`           | 5 keys, concurrency 10                   | interleaved kills + partitions           |
| `snapshot-install`| 5 keys, ~20 ops/s for 180 s (time-paced) | target node down 90 s while 512+ ops commit, forcing the leader to compact past it; on restart it must adopt a snapshot (state + idempotency tokens) |
| `soak`            | 5 keys, concurrency 10, 20 ops/key (100) | long: 8 kill/start + 2 partition/heal    |
| `marathon`        | 5 keys, concurrency 10, 400 ops/key (2000) | long gauntlet: every node a fault victim (shuffled), three 15 s holds (each forces compaction + snapshot install), double-kills at quorum 3/5, 2v3 + single-node partitions, churn bursts (~2½-3 min of faults) |
| `endurance-smoke` | 5 keys, 20 ops/s, concurrency 10, ~7000 data ops | **standalone**: 3 chaos rotations (kill/start cycles + one 2v3 partition/heal), ~6.7 min — smoke of the endurance harness at realistic pace |
| `endurance`       | 5 keys, 20 ops/s, concurrency 10, ~195k data ops | **standalone**: 80 chaos rotations with 75 s holds (single + double kills at the thinnest 3/5 quorum, 2v3 partitions, churn bursts, isolations), ~2h45m — sustained consistency soak |
| `endurance-hot`   | 50 keys, 120 ops/s (target), concurrency 10, ~500k data ops | **standalone**: the same 70-rotation chaos profile as `endurance` at ~6× the rate and 10× the key breadth, ~2h30m — pushes throughput, memory, and network under the 320 MB per-node heap ceiling |
| `endurance-extreme` | 100 keys, 180 ops/s (target), concurrency 10, ~970k data ops | **standalone**: the highest-load soak — 2× the WGL-validated register surface of `endurance-hot` at 1.5× the pacing target under the same 75 s-hold chaos (50 rotations, every restart a forced snapshot install), ~1h30m — write count stays inside `endurance-hot`'s proven ~540k token budget |
| `storm-smoke` | 200 keys, 240 ops/s (target), concurrency 10 | **standalone**: the exact `endurance-storm` profile shortened — 3 nemesis rotations (60 s holds, double-kill, 2v3 partition, the `:compound-kill` phase) under a 400 s limit (~7 min): proves clean termination and the compound phase before committing to the full run |
| `endurance-storm` | 200 keys, 240 ops/s (target), concurrency 10 | **standalone**: the top of the stress ladder — 45 rotations of [kill a victim → hold 60 s → start] under a 75 min limit, with the new `nemesis-storm` chaos incl. the `:compound-kill` phase (a partitioned node killed while its partner holds a divergent minority tail). **RED 2026-12-15 — defect #7 (stale read after committed write), deferred: `design/FOLLOWUP-2-DURABLE-RAFT-LOG-SPEC.md`** |
| `two-kill-storm` | 50 keys, 120 ops/s, concurrency 10 | **standalone**: the 2-kill (non-majority) boundary — 12 rotations of [kill node4+node5 → hold 60 s → start both] under a 30 min limit; safe by proof within one connected group. **RED 2026-12-16 — defect #8 (stale leader via split quorum-wipe). 2026-12-17: auto-reconnect (A1+A2+A3+A4+A5, ON by default since A5) landed and closed the defect-#8 split-permanence shape; still RED in a narrower, transient shape (25 stale reads in the post-heal storm window, no lost writes, converging) — residual is the in-memory-log catch-up limit (defect #7 class), full closure pending the F2 durable log (deferred). **2026-12-18 (A5, default ON): re-run landed at 34 stale-read keys — the observed run-to-run band is 25–34 (A1+A2 31 / A3 25 / A5 34); same shape, 0 `:fail`, no lost writes, converging (best final convergence yet, 31/50). Close approved 2026-12-18 with the residual documented.** `design/AUTO-RECONNECT-SPEC.md` / F2 spec** |
| `large-values` | 20 keys, ~20 ops/s, concurrency 10, 180 s | **standalone**: large-payload pressure — payload size from `RAFT_JEPSEN_PAYLOAD_BYTES` (131072–1048576 for 128 KB–1 MB); 2 chaos rotations with 30 s holds (forced snapshot installs). Run against the tiering overlay (`docker-compose.jepsen.tiering.yml`) to trip hot/cold demotion + promotion under chaos; live state stays keys × payload (≤20 MB), the volume axis is bytes moved (~1.8 GB of writes at 1 MB). GC logs on container stdout (`-Xlog:gc*=info,gc+age=trace`). |

**Measured throughput on this host (2026-12-13):** `endurance-hot`'s **120 ops/s
target achieves ~55 on this host** (55.28 ops/s measured over 9,003.7 s → 497,703
data ops). The full-rate ~1.1M-op projection assumed 120 ops/s was sustainable;
this host cannot hold it under the 320 MB per-node heap cap plus harness load.
That is a host ceiling, not a product regression — the liveness gate passed
(zero `:fail` data ops).

**Post-fix closeout (2026-12-14):** after the INSTALL-RESPONSE TERM POISONING
fix, the same `endurance-hot` suite ran GREEN at **99.16 ops/s** (892,426 data
ops over 9,000.1 s, zero `:fail`, all 50 keys WGL-valid) — the pre-fix RED-era
stalls (append-rejection loops) were consuming most of the ceiling.

**The bar (pass/fail):** WGL linearizability over the Knossos `Register` model,
checked **per key**. It validates both the writes *and* the values reads return,
so a stale-after-write or never-written value is flagged as invalid. Liveness is
enforced by the client (ops retry to `:ok`; a `:fail` data op may never reach the
history).

**Informational (never the gate):** throughput (ops/s) and latency quantiles,
recorded per suite under `:results.perf`. The perf checker always reports
`:valid? true` by construction, so it can never flip the verdict.

## Negative control (proof the gate is not a no-op)

`negctl` feeds two hand-built single-key histories through the *same*
`tests/checker` object the suites use — no cluster required:

- `negctl-stale` — write 100 → write 200 → read returns **100** (stale). The
  read's `:invoke` is strictly after the second write's `:ok`, so no
  linearization can justify that value: the bar **must** return
  `:valid? false`.
- `negctl-valid` — the identical shape with a legitimate read of 200: the bar
  **must** return `:valid? true`.

```sh
java -Xmx1g -cp "$CP" clojure.main -m raftcache.runner negctl   # exit 0 iff both assertions hold
```

Passing both at once is the negative control from `design/JEPSEN.md`'s
definition of done ("product mutations that reintroduce a stale read are
caught"): it fails if the gate passes everything, fails everything, or silently
degrades to `:valid? :unknown` (the state `check-safe` reports when a checker
throws).

## Prerequisites

- Java 17 and Maven
- Docker, with `docker compose` available
- `sudo` access (the nemesis applies faults from the host via `docker` + `nsenter`)

## Quick start

From the repo root:

```sh
# 1. Build the image and start the 5-node cluster
docker build -t raftcache .
docker compose -f docker-compose.jepsen.yml up -d
docker compose -f docker-compose.jepsen.yml ps

# 2. Run the suites (from the repo root; -am resolves the in-repo modules
#    from target/classes, so no `mvn install` is needed)
CP="$(mvn -B -q -pl jepsen -am compile dependency:build-classpath -Dmdep.outputFile=/dev/stdout 2>/dev/null):$PWD/jepsen/src/clj"
java -Xmx1g -cp "$CP" clojure.main -m raftcache.runner all

# 3. Generate the report (exits 0 iff every suite is green)
python3 report_gen.py
```

`all` runs all eleven battery suites in order and prints `ALL SUITES COMPLETE: GREEN`
(or `RED`) at the end. Run one suite in isolation by replacing `all` with its name,
e.g. `register`, `kill-leader`, `soak`. `negctl` runs the cluster-free negative
control described above.

**TLS + static password.** The harness defaults to plaintext. To run against a
secured cluster, start it with the TLS overlay and tell the harness the same
settings (it reads the environment, not the compose file):

```sh
RAFT_PASSWORD=s3cret docker compose -f docker-compose.jepsen.yml \
    -f docker-compose.jepsen.tls.yml up -d
RAFT_TLS=true RAFT_PASSWORD=s3cret java -Xmx1g -cp "$CP" clojure.main -m raftcache.runner all
```

`RAFT_TLS=true` makes the client speak TLS and accept any self-signed
certificate; `RAFT_PASSWORD` is presented in the handshake. Without the
overlay, a TLS-secured cluster rejects the plaintext harness (and vice versa) —
that mismatch is a setup error, not a consistency signal. The security flags
only change transport, not the consistency model under test.

The four long-duration suites (`endurance-smoke`, `endurance`, `endurance-hot`,
`endurance-extreme`) are **not** in `all` by design — each needs a 1½-2¾ h
exclusive window (a few minutes for `endurance-smoke`). Run them in isolation
with a larger client heap (the checker holds the full multi-hour history in
memory):

```sh
java -Xmx4g -cp "$CP" clojure.main -m raftcache.runner endurance-hot
```

**Exit codes:** `0` = validated (or negative control passed), `1` = not valid,
`2` = usage error.

## Commands

Build the classpath once (from the repo root; `-am` compiles
`raftcache-core`/`raftcache-client` and puts them on the classpath as
`target/classes`, so the harness always runs the code in this tree — no
`mvn install` into the local repo):

```sh
CP="$(mvn -B -q -pl jepsen -am compile dependency:build-classpath -Dmdep.outputFile=/dev/stdout 2>/dev/null):$PWD/jepsen/src/clj"
```

Run a single suite (or `all`):

```sh
java -Xmx1g -cp "$CP" clojure.main -m raftcache.runner register
java -Xmx1g -cp "$CP" clojure.main -m raftcache.runner all
```

Regenerate the Markdown report from the on-disk evidence:

```sh
python3 report_gen.py        # rewrites REPORT.md; exit 0 green / 1 red
```

Cluster lifecycle (from the repo root):

```sh
docker compose -f docker-compose.jepsen.yml ps    # status
docker compose -f docker-compose.jepsen.yml down  # tear down (wipes the cluster)
```

## Reading the results

- **Live output** — `runner.clj` pretty-prints each suite's full result map,
  including the `:linearizability` verdict and `:perf` stats.
- **`REPORT.md`** — the rendered report: a verdict line, a summary table, and a
  per-suite detail section (latency quantiles, a throughput-over-time window
  table, and the completion mix).
- **Raw evidence** — every suite leaves its history and result on disk under
  `jepsen/jepsen-data/<suite>/latest/` (gitignored):
  - `results.edn` — the checker's verdict and perf stats.
  - `history.edn` — the timestamped op history WGL analyzed.

`report_gen.py` re-derives the verdict directly from `results.edn`, so the report
and exit code are the gate: it fails (exit 1) if any suite is missing, invalid, or
carries failures.

## Notes

- **`run` vs `data span`.** In the report, `run` is the full wall-clock span of
  the suite (including fault injection); `data span` is the window over which data
  ops were issued and is the basis for the throughput/latency numbers. Under
  sustained faults the clients block-retry, so the two differ — most visibly in
  `soak` (~85 s of faults against a ~0.5 s data span) and `marathon`
  (~2½-3 min of faults against a data span of a few seconds).
- **Fault ops** are counted for context only; they carry no read/write semantics
  and are stripped before WGL runs, so they do not affect the consistency verdict.
