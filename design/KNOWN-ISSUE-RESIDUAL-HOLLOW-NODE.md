# KNOWN ISSUE — Residual HOLLOW-NODE STALE READ (defect #6 residual) — CLOSED

**Status:** CLOSED (GREEN, 2026-12-15). The G8 campaign (spec
`design/G8-APPLIED-STATE-CONSISTENCY-SPEC.md`, fix `794dfc4`) closed the residual:
the closeout `endurance-extreme` re-run (fresh cluster, test version `794dfc4`) is
**GREEN — `:linearizability {:valid? true}`, `:failures []`, zero `:fail`** — run 4's
3 wounds (keys 83/84/98) → 0. The fix makes the suppression decision about the
write's **effect** (recorded per token: key, exact data, stamped version; plus the
per-key mutation order and the flush marker), suppresses only when the effect is
still in the data or a later mutation superseded it, otherwise **applies** (the safe
direction — the wound shape is healed, never suppressed stale); the adopt is one
atomic critical section that reconciles against (I-APPLY) before the boundary
advances, so a wound state is never published on an adopting node. Not the §8.6
watermark; nemesis/gate/checker untouched (`negctl` PASS). Full record: postmortem
§10 (`design/ENDURANCE-EXTREME-WGL-POSTMORTEM-2026-12-14.md`) and the defect #6
CLOSED note in `design/JEPSEN.md`. The remainder of this document is the historical
record of the OPEN state (the issue, the 3 wounds, the repro recipe).

**Historical status (superseded):** was OPEN (RED). The committed-index vote rule
(shipped, `6cc3620`) cut the wound population **17 → 3 (82%)** but did not eliminate
it; the residual was escalated to **G8** and closed by the campaign above.

**Do not** "fix" this by re-introducing the removed two-gate
"LEADER-COMPLETENESS" watermark (postmortem §8.6 — it livelocked a live 5-node test).
**Do not** weaken the nemesis, the gate, or the checker to make the run go GREEN.

---

## 1. TL;DR

A node can end up **holding an idempotency token for a committed write while not
holding that write's data**. When it later serves a read for that key, the read entry
pins `getData(key)` (the *stale* value), and any retry of the write is **suppressed**
(the token is present), so the stale value persists and is served. This is a
**state-consistency** failure, not an **election** failure — the serving node may have
won its term legitimately. The committed-index vote rule bounds *who may lead*; it cannot
bound *what a node's state machine holds* when it serves a read.

The violated invariant:

> **(I-APPLY) `hasAppliedWriteToken(T)  ⇒  the state machine's data reflects the effect of
> the write whose token is T`.**

The single-node apply path upholds (I-APPLY) by construction (BUG-3 data-first,
token-second, `StateMachineBridge.applyLog:157-169`). The **install/adopt** path and the
**apply↔adopt interleaving** do not verify it — they install the sender's token set and
data as independent operations, and `applyLog` suppresses a write on token presence
alone. That is the gap.

## 2. The exact issue (the wound shape)

Every wound is the identical shape, proven from `results.edn` (run 4):

1. A **committed write** W to key K (carrying idempotency token T) at log index `i`.
2. A **read** of key K at a **higher** log index `j > i`, returning a value **older than**
   W's value — i.e. the pre-W value.
3. Zero liveness `:fail`: the write's `:ok` and the read's `:ok` both completed.

Because `j > i`, W was committed (and, on any node that applied up to `j`, must have been
applied) *before* the read was served — yet the serving node returned the pre-W value.
The only way a non-stalled node does that is to take the **idempotent-no-op branch** in
`applyLog` (token `T` present → skip the mutation, `StateMachineBridge.java:147-155`)
while `getData(K)` still holds the pre-W value. **Token present, data absent: (I-APPLY)
is violated.**

### The three wounds (run 4, ground truth)

| key | committed write (value, index, token) | stale read (value, index) | checker |
|-----|----------------------------------------|---------------------------|---------|
| 83  | 742, 818666, `bd98d607-6db0-4984-8c5b-ba2ba4176e15` | 166, 818839 | `742≠166` |
| 84  | 538, 818668, `7fef565e-5589-4c35-ab1c-c2f03e36f0df` | 316, 818848 | `538≠316` |
| 98  | 335, 818672, `e94a4e89-fcda-4af6-af55-62b240ec72e9` | 181, 818872 | `335≠181` |

`results.edn` (run 4) `:time` (ns) for reference:
- key 83 — write @ `2699329655780`, read @ `2701151817303`
- key 84 — write @ `2699329981967`, read @ `2701246596458`
- key 98 — write @ `2699337488039`, read @ `2701284319652`

The writes are ~30–45 min (wall) / ~170–200 log-indices before the reads: a **long-lived
divergence**, not a transient race — the node was missing those committed writes and
served the stale value when it became leader.

## 3. What is proven vs. hypothesized

**Proven (from run 4 artifacts + container logs):**
- 3 linearizability failures (keys 83/84/98), all stale reads of lower-index committed
  writes; 0 liveness `:fail`; 629,355 data completions.
- Apply was **not** frozen: `appliedTokens` tracked healthily behind the log tail through
  the wound window (index 409445 → appliedTokens 204266, ~2:1). So this is **not** an
  apply-liveness stall.
- The wound window (01:01:10–01:03:29 EST = 06:01:10–06:03:29 UTC) is a
  **leader-rotation storm**: terms 287→354, 1–2 s flips across all five nodes, constant
  `Stepped down from leader before entry was committed — replying NOT_LEADER (retryable)`.
- The vote rule **fired** in the window (e.g. node-1 denied node-2 on committed index,
  node-2 granted node-1), confirming the shipped mechanism is live — yet the residual
  wound still occurred. So the rule is working as designed and the residual is a
  different (state) axis.

**Hypothesized (the exact interleaving that first breaks (I-APPLY) — to be pinned by the
G8 RED→GREEN test, NOT yet proven):**
- (H1) **apply↔adopt interleaving:** `applyLog` does `setData` then `addAppliedWriteToken`
  as two separate synchronized calls; `adopt()` does `restore` then
  `replaceAppliedWriteTokens` as two more. If an in-flight apply of W (token T) interleaves
  with a snapshot `adopt()` whose data does not reflect W, the result can be
  `data = pre-W value` + `T ∈ tokens`. The `adopt()` javadoc assumes "no in-flight
  applications" (single-threaded mailbox), but the storm's install/append overlap is the
  exact surface that stresses that assumption.
- (H2) **snapshot captured behind committed:** a leader whose *applied* position lags its
  *committed* position captures a payload missing a committed write W, with W's token
  either absent or present; an adopter that then suppresses W (token present) but lacks
  its data serves the stale value. The vote rule does not check applied-vs-committed.
- (H3) **log compaction/truncation before replay:** W is committed, then compacted out of
  the adopter's log before it replays W, while a later snapshot supplies T without W's
  data — the adopter can never re-apply W (replay guard) yet suppresses its retry (token).

All three reduce to the same violated invariant (I-APPLY) on the **install/adopt** and
**apply↔adopt** surface. The G8 spec targets the invariant directly.

## 4. Why the vote rule cannot close this

The committed-index vote rule (`6cc3620`) changes *who may win an election*: a voter that
holds committed data refuses a candidate behind it. It is a strictly stricter grant rule
(safe by construction, at most a liveness cost). But it operates at the **vote gate** on
the **committed index** — a *log-level* datum. It says nothing about whether the winner's
**state machine** reflects its committed log, nor about the **applied-token set** a node
adopts. A node that legitimately wins (mid-churn, low-committed) can still hold a token
without its data and serve a stale read. The rule reduced the *population* of such
winners (17 → 3); it cannot bound the *state* of the residual ones. Hence G8.

## 5. Reproduction recipe (run the results again)

Everything needed to re-run `endurance-extreme` and observe the residual wound.
**Do not modify** the nemesis, the checker, or the suite to "help" it pass — the bar must
stay intact (`negctl` must still hard-reject the stale-read shape).

### 5.1 Suite parameters (from `jepsen/src/clj/raftcache/tests.clj`)

- `endurance-extreme` = `(endurance-test "endurance-extreme" 5400 50 75 180 (vec (range 1 101)))`
  - **100 keys** (1..100), **10 clients** (`base-test name 10`), **180 ops/s** target
    (`gen/stagger (1.0/180)`), **5,400 s** (90 min) `gen/time-limit`.
  - **Nemesis** `(nemesis-endurance 50 75)`: 50 cycles of
    [kill a rotating victim → hold **75 s** → start], interleaved with a rotating light
    phase — `:double-kill` (kill b, 20 s, start), `:partition-2v3` (partition [a b], 12 s,
    heal), `:churn` (3× rapid kill/start of a random node), `:isolate` (partition [a], 10 s,
    heal). Max **2 concurrent kills** (quorum 3/5).
  - **The 75 s hold is the G8 surface:** the surviving quorum commits well past the
    compaction trigger (512 entries) while the victim is down, so **every one of the 50
    restarts is a forced snapshot install** — the token-through-snapshot path is exercised
    **50× per run**. A restarted node is a **fresh incarnation** (empty volatile log) that
    must adopt a snapshot (state + idempotency-token set) before it can serve
    (in-memory contract).

### 5.2 Build + run (exact commands)

```bash
# From the repo root (all commands below are repo-relative).

# 1) Build the image (both fixes must be in the shipped classes — verified via
#    `docker run --rm --entrypoint grep raftcache -ac <token> /app/classes/<path>.class`).
./bin/docker-image.sh

# 2) Fresh 5-node cluster (docker-compose.jepsen.yml).
docker compose -f docker-compose.jepsen.yml down
docker compose -f docker-compose.jepsen.yml up -d
docker compose -f docker-compose.jepsen.yml ps   # all 5 healthy before launching

# 3) Runner (JRE-only image; the runner is a separate JVM on the host).
#    -Xmx4g runner; per-node heap cap -Xmx320m (set in compose) — an OOM kill must not
#    masquerade as a consistency RED.
java -Xmx4g -cp "$(mvn -B -q -pl jepsen -am compile dependency:build-classpath -Dmdep.outputFile=/dev/stdout 2>/dev/null):$PWD/jepsen/src/clj" \
     clojure.main -m raftcache.runner endurance-extreme
#    → ~90 min. Run in the BACKGROUND; do NOT poll. Artifacts land under
#    jepsen/jepsen-data/endurance-extreme/<timestamp>/ (results.edn, history.txt, jepsen.log).

# 4) Gates (must all be GREEN before the run is meaningful):
mvn -pl raftcache-server test        # server suite
mvn test                             # full reactor BUILD SUCCESS
java -Xmx4g -cp "$(mvn -B -q -pl jepsen -am compile dependency:build-classpath -Dmdep.outputFile=/dev/stdout 2>/dev/null):$PWD/jepsen/src/clj" \
     clojure.main -m raftcache.runner negctl    # must PASS

# 5) Report (on a GREEN closeout):
python3 jepsen/report_gen.py
```

### 5.3 How to read the result

- **GREEN (defect #6 closed):** `results.edn` `:linearizability {:valid? true ...}`,
  `:failures []`, `:perf {:valid? true}`, zero `:fail`. Then `report_gen.py`, commit
  (product + tests + postmortem + `JEPSEN.md` + `REPORT.md`), push.
- **RED (residual persists):** `:linearizability {:valid? false ... :failures [keys]}`.
  For each failing key in `results.edn`, record the `previous-ok` write (value, index,
  `idempotency-token`) and the stale `:op` read (value, index) — the exact
  (I-APPLY)-violating pair. Compare the failing-key count against run 4's 3 to measure
  any further reduction/regression.

### 5.4 Run history (baselines)

| run | started (EST) | result | failing keys |
|-----|---------------|--------|--------------|
| 1   | 2026-12-14 08:04 | RED | 1 (key 69) — defect #5 |
| 2   | 2026-12-14 16:21 | RED | **17** — defect #6 (behind-node leader) |
| 3   | 2026-12-14 21:24 | HUNG (no results.edn) | — |
| 4   | 2026-12-15 00:16 | **RED (ground truth)** | **3** (83/84/98) — defect #6 residual → G8 |

Run 4 artifact dir:
`jepsen/jepsen-data/endurance-extreme/2026-12-15T00:16:15.659737943-05:00/`.

## 6. References

- Postmortem §9 (closeout re-run + quantification + mechanism):
  `design/ENDURANCE-EXTREME-WGL-POSTMORTEM-2026-12-14.md`.
- Defect ledger entry #6: `design/JEPSEN.md`.
- **G8 spec:** `design/G8-APPLIED-STATE-CONSISTENCY-SPEC.md`.
- Apply path + invariant: `raftcache-server/.../lib/data/StateMachineBridge.java`
  (`applyLog` L132-209, `adopt` L264-287, `onSnapshotInstalled` L107-130).
- Map-owned applied state: `raftcache-server/.../lib/data/PartitionMap.java`
  (`captureState` L297-303, `restore` L319+, `replaceAppliedWriteTokens` L270-274,
  `hasAppliedWriteToken` L255-257).
