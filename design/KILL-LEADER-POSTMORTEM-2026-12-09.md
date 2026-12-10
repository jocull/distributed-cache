# kill-leader Linearizability Post-Mortem — 2026-12-09

**Status: OPEN product bug — the Jepsen gate is correct; RaftCache is not.**
Recorded on `finish-jepsen` alongside the `kill-leader` nemesis differentiation
that exposed it. The product read path is the follow-up work item; this document
is the evidence and the mechanism, not the fix.

**Run analyzed:** `jepsen/jepsen-data/kill-leader/2026-12-09T20:37:14.656079328-05:00/`
(full `all` run of 2026-12-09 ~20:37; this is the only RED suite of the seven).
5-node Docker cluster (`node1`–`node5`, 127.0.0.1:9101–9105), Jepsen 0.3.16,
bar = WGL write-linearizability over the Knossos `Register` model, per key, with
both writes and read return values validated.

**Verdict: RED (a genuine product defect, not a harness artifact).** WGL reports
key 2 non-linearizable; the contradiction is reproducible by hand from invoke/ok
times alone (single client clock) plus return values — independent of WGL's
internals. The `negctl` negative control (committed in the same batch) proves the
gate adjudicates this class: it hard-rejects an identical stale-read shape and
passes the valid shape.

---

## 1. The violation (key 2, proven)

Data ops for key 2 with the relevant values (`read` return value shown; `ns` is
`System.nanoTime`, all on the one client JVM so they are mutually comparable):

| op            | proc | invoke (s) | ok (s)     | value |
|---------------|------|-----------:|-----------:|-------|
| `read₁`       | P2   | 0.472731   | **10.4996** | **227** |
| `write 67`    | P2   | 10.49979   | 10.54690   | 67    |
| `write 21`    | P2   | 10.54714   | 10.59320   | 21    |
| `write 227`   | P3   | 0.487026   | **10.61149** | **227** |
| `read₂`       | P2   | 10.59336   | 10.63604   | **227** |

The ok-of-op-precedes-the-next-invoke fact (a client observes an `ok` only before
it issues the following op) forces:

```
read₁ (ok 10.4996) < write67 (invoke 10.4998)
write67 (ok 10.5469) < write21 (invoke 10.5471)
write21 (ok 10.5932) < read₂ (invoke 10.5934)
   ⇒  read₁ < write67 < write21 < read₂
```

Register (last-write-wins) value constraints:

- `read₁` returned **227** ⇒ the last write before it must be the 227-writer,
  `write227` ⇒ `write227 < read₁`.
- `read₂` returned **227** and `write21 < read₂`; since `write21` wrote 21 (≠227),
  the last write before `read₂` must be `write227` ⇒ `write21 < write227 < read₂`.

Combine:

```
write227 < read₁ < write67 < write21 < write227     (cycle — no linearization)
```

**No linearization exists.** WGL's own counterexample (key 2, `results.edn`)
agrees: linearizing `write21` immediately before `read₂` yields register state
`{value 21}` and flags `#knossos.model.Inconsistent{:msg "21≠227"}` on
`read₂` (`:op` index 93, `:previous-ok` = `write227` index 90).

## 2. The anomaly, precisely

`read₁` completed at `ok 10.4996 s` and returned **227**. The only write of 227 is
`write227`, whose commit (`ok 10.61149 s`) is **~112 ms later** than `read₁`'s own
ack — and ordered *after* `write67` and `write21` in the durable order
(23 → 995 → 252 → 530 → **67 → 21 → 227**). So `read₁` returned a value whose
commit is positioned **after** the read. In Raft terms: **the read observed a value
that was not yet committed at the read's linearization point** — an early read of
an uncommitted entry, surfacing across a leader change.

## 3. Evidence

- **Both anomalous ops were in flight across the failover and completed on the
  10 s timeout.** `read₁` duration = `10.4996 − 0.4727 = 10.027 s`; `write227`
  duration = `10.61149 − 0.4870 = 10.124 s`. Both are just over
  `RemoteCacheClient.DEFAULT_REQUEST_TIMEOUT = Duration.ofSeconds(10)`
  (`raftcache-client/.../cache/RemoteCacheClient.java:117`).
- **`node2` was killed mid-flight:** the nemesis `kill node2` completed at
  `ok 0.8067 s` — after both invocations (0.4727 s / 0.4870 s) and before both
  acks (10.4996 s / 10.6115 s). Nemesis sequence for this run: kill/start
  `node2` (0.807 s / 4.050 s), kill/start `node3` (7.373 s / 10.773 s),
  kill/start `node1` (13.774 s / 17.366 s) — three cycles, each a **different**
  randomly-chosen node.
- **Non-deterministic:** the standalone `kill-leader` re-run moments earlier
  (2026-12-09 ~20:35, same nemesis) was **GREEN**; this `all` run (20:37) is RED.
  It is a race that the stronger nemesis raises the odds of, not a deterministic
  failure.
- **Not a clock artifact:** every timestamp here is on the one client JVM
  (`System.nanoTime`), so the ordering facts hold regardless of cross-node clock
  skew. The anomaly is server-side (the *values* returned vs. the *commit order*),
  not a measurement problem.

## 4. Mechanism (code-grounded, leading hypothesis — root-cause in the product fix)

The client is strict and was not the source of the bad value:

- **Reads are local-serving** — "served from whatever node answers — the leader
  when one is known …, otherwise a bootstrap node"
  (`RemoteCacheClient` class javadoc, "Write & read semantics").
- On a **NOT_LEADER** reply the payload is **never trusted** (only the redirect
  hint is) and the call rotates to the next candidate, each node at most once
  (anti-loop). On a **silent/timeout** peer the per-request 10 s bound fires and
  the call rotates likewise. So the ~10 s ops are: attempt → 10 s timeout against
  the dying leader → rotate → answered by a live node.
- `client.clj#invoke!` adds an outer retry (20–100 ms backoff, 30 s deadline),
  but here the single op resolves within one `RemoteCacheClient` call (one
  `invoke` → one `ok`, same index), so the 10 s span is the client's own
  timeout+rotate, not the Jepsen driver's loop.

The defect class: **a read is answered by whatever node holds the value locally,
without requiring that value to be durably (majority-)committed at the read's
time.** During the failover, a node that had `write227` in its local log/cache
served `read₁` **227** before `write227`'s commit landed on the (new) leader
(~112 ms later), and meanwhile `write67`/`write21` committed in between. Client-
observable result: the read sees a value "ahead" of the durable commit order —
exactly the cycle in §1.

Two candidate server-side sub-mechanisms (disambiguate in the fix; both land on
the same client-observable defect):

- (a) The read-only-entry / read-index path captured the **last log value including
  a not-yet-committed entry** (served from log tail, not committed index) while a
  demoted/ex-leader still answered — i.e. a read served before commit.
- (b) A retried `write227` re-committed on the new leader at a position *after*
  `write67`/`write21`, but the serving node still had `227` from its pre-kill log
  and answered the read from local state, so the read's value and the write's
  commit order disagree.

Either way the product must ensure **a read only returns a value that is
majority-committed at or before the read's linearization point** (read-index /
lease / leader-only serving of a committed index), or the write-retry path must
not change the client-observable commit order of an already-acknowledged op.

## 5. Why the gate caught it (this is the gate working, not failing)

- **Task 2 (nemesis differentiation)** changed `kill-leader` from the old
  "two cycles on the same random node" to **three kill/start cycles, each on a
  freshly-random node** — genuinely distinct from `register-multi` (one
  occasional kill). The stronger churn raises the probability of an in-flight
  op straddling a leader change, which is precisely the race in §4. The old
  nemesis never hit it; the new one did. That is the dedup goal *and* the proof
  the gate is not a no-op.
- **Task 1 (`negctl` negative control)** feeds a synthetic stale-read history
  (`write 100 → write 200 → read→100`) through the *exact* composed checker
  (`tests/checker` = WGL/Register + informational perf) and asserts `:valid?
  false` (hard-reject, non-empty `:failures`) for the stale shape and `:valid?
  true` for the valid shape. A degraded `:valid? :unknown` (what `check-safe`
  emits on a checker exception) deliberately does **not** count as a pass — so a
  gate that silently degrades cannot be mistaken for a pass. This run's RED is
  the *real* WGL verdict on *real* traffic, the same bar `negctl` exercises on
  synthetic traffic.

## 6. Reproduction

The race is non-deterministic; it reproduces under sustained leader churn.
Cluster up (5 nodes, 9101–9105), then:

```sh
CP="$(cat <jepsen-classpath>):jepsen/src/clj"
# single suite (fast; re-run until it REDs)
java -Xmx1g -cp "$CP" clojure.main -m raftcache.runner kill-leader
# or the full seven (this run was an `all`)
java -Xmx1g -cp "$CP" clojure.main -m raftcache.runner all
# negative control — must PASS (one command), proves the bar adjudicates
java -Xmx1g -cp "$CP" clojure.main -m raftcache.runner negctl
```

Evidence for this run:
`jepsen/jepsen-data/kill-leader/2026-12-09T20:37:14.656079328-05:00/` —
`independent/2/history.edn` (the key-2 subhistory, §1) and
`independent/2/results.edn` (the WGL counterexample). `jepsen/REPORT.md`
(regenerated) now records the RED verdict.

## 7. What this is NOT (to keep the next triage fast)

- **Not a WGL false positive.** The §1 cycle is hand-proven from invoke/ok times
  + return values; WGL just happens to find the same contradiction.
- **Not the perf checker.** `perf/info-perf` never throws and cannot affect the
  verdict; the top-level `:valid?` here is the WGL verdict.
- **Not a client bug of the "trusted a NOT_LEADER payload" variety.** The client
  discards NOT_LEADER payloads and rotates; the defect is a value *served locally
  before commit*, per §4.
- **Not the harness no-op'ing.** `negctl` (Task 1) proves the same composed
  checker hard-rejects a stale read and accepts a valid one.

## 8. Follow-up (separate work item — the product fix)

Root-cause the read path so a read only returns majority-committed state
(read-index/lease or leader-only committed-index serving), or make the
write-retry path preserve the client-observable commit order across a leader
change. Then re-run `kill-leader` repeatedly (it is racy) until the violation
stops appearing, and confirm `negctl` still passes. Re-generate `jepsen/REPORT.md`
so the verdict reflects the fixed product.
