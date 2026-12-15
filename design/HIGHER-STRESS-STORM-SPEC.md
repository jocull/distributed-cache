# Higher-Stress Campaign — `endurance-storm` (post-G8)

**Status:** OPEN (2026-12-15). `storm-smoke` in flight; full run pending.
**Branch:** `finish` · **Baseline:** post-G8 GREEN (`794dfc4`, defect #6 CLOSED,
`endurance-extreme` `:linearizability {:valid? true}` / `:failures []` / zero `:fail`).

## 1. Why this campaign

Two documents pin this run as the next step:

- `design/ENDURANCE-EXTREME-WGL-POSTMORTEM-2026-12-14.md` §7:
  > with the top of the current ladder closed GREEN, the planned next step is
  > the higher-stress campaign per the objective (longer / higher rate /
  > broader surface than `endurance-extreme`).
- `design/G8-APPLIED-STATE-CONSISTENCY-SPEC.md` §8 (out of scope):
  > Raising the register surface / rate beyond `endurance-extreme` (the
  > higher-stress campaign comes after G8 is GREEN).

G8 is GREEN (2026-12-15 closeout, postmortem §10). This campaign is the
search for FURTHER defects under the campaign's highest stress envelope.
Closeout discipline is the campaign's standing one:

    RED -> in-process RED->GREEN discriminator test -> product fix ->
    full module + reactor gates -> negctl -> fresh cluster -> re-run GREEN ->
    postmortem -> commit + push.
    GREEN -> report_gen -> JEPSEN.md ledger note -> commit.

## 2. What makes it higher stress (each axis vs `endurance-extreme`)

| axis              | endurance-extreme            | endurance-storm              |
|-------------------|------------------------------|------------------------------|
| register surface  | 100 keys                     | **200 keys (2x)** — 2x the WGL-validated registers, 2x the state riding in every snapshot |
| rate target       | 180 ops/s                    | **240 ops/s (1.33x)** — more in-flight retry/redirect pressure under chaos |
| chaos rotations   | 50 × [kill → 75 s hold → start] | **45 × [kill → 60 s hold → start]** — 60 s holds still commit 3k+ entries at the measured ~130-180 ops/s (6x the 512-entry compaction trigger), so every restart is a forced snapshot install |
| nemesis shape     | double-kill / 2v3 / churn / isolate | **adds `:compound-kill`** (below) — a shape no earlier suite has exercised |
| wall / budget     | 90 min / 5400 s              | 75 min / 4500 s             |

### 2.1 The new shape: `:compound-kill`

    partition [a b] → hold 3 s → KILL b (a PARTITIONED node)
    → hold 10 s → start b → heal → settle 5 s

While b is down, a — still isolated on the 2-node minority side — keeps
running and may accumulate an UNCOMMITTED divergent log tail (the minority
cannot commit, but it can append). b loses its volatile log entirely and on
rejoin MUST adopt a snapshot from the majority — while a's divergent tail is
still live and about to be discarded by log matching. So the two
convergence paths this campaign has already had to fix (snapshot adopt with
idempotency effect records — G8; divergent-tail replication and
capture-coordinates snapshot boundary — #5) are exercised on the SAME pair
of nodes in the SAME window, interleaved with client traffic.

Liveness is preserved by construction: the 3-node majority side stays up and
quorate for the entire phase (b is on the MINORITY side), and the phase never
exceeds one concurrent kill — the campaign's proven-safe nemesis ceiling
holds at every point (never below three live, committing nodes).

## 3. Sizing against the proven ceilings

- **Write budget (heap):** each write's token stays in the node's unbounded
  `appliedWriteTokens` set (~130 B/token) and rides in every snapshot; a
  snapshot install transiently double-holds the set. `endurance-hot` proved
  ~540k writes ≈ 256 MB peak — ~20% under the 320 MB per-node `-Xmx320m`.
  `endurance-storm` at a full 240 ops/s for the whole 75 min would sustain
  240 × 4500 / 2 ≈ 540k writes — exactly that proven budget; at the host's
  MEASURED ceiling under chaos (~130-180 ops/s; `endurance-extreme` measured
  131.94 ops/s at a 180 target) the expected count (~300-400k) stays well
  inside it. So an OOM kill cannot masquerade as a consistency RED.
- **Client:** runner `-Xmx4g` (unchanged); 10 client threads (unchanged);
  30 s per-op retry deadline (unchanged).
- **Termination:** the nemesis is finite and self-pacing (45 × ≈88 s ≈ 66
  min), under the 4500 s (75 min) time-limit with ~9 min margin — the same
  contract `endurance`/`endurance-hot`/`endurance-extreme` proved; the
  client writes until the deadline, the run drains, the checker runs.

## 4. The unchanged bar

WGL linearizability over the Register model, both writes and read return
values validated, per key (200 keys), nemesis ops stripped as in every suite;
liveness by driver contract (ops retry to `:ok`, no `:fail` data op may
reach the history). `negctl` remains the cluster-free proof the gate
adjudicates. The checker, the client, and the nemesis effect functions
(`raftcache.nemesis`) are UNCHANGED; this campaign only adds a suite and a
nemesis SEQUENCE (the test data), per the campaign rules.

## 5. Results

- `storm-smoke` (2026-12-15T15:51-15:57, run
  `jepsen/jepsen-data/storm-smoke/2026-12-15T15:51:06.527053903-05:00`):
  **GREEN** — `:linearizability {:valid? true}`, `:failures []`, zero `:fail`:
  65 582 data ops (32 797 reads ok / 32 785 writes ok), 400 s, **163.9 ops/s
  sustained at a 240 target** (confirms the cluster-side ceiling the sizing
  assumes -> full run expected at ~370k writes, inside the ~540k budget).
  All three light phases of the new rotation fired, including the NEW
  `:compound-kill` phase, fully healed at the end.
- `endurance-storm` (full): _pending_
