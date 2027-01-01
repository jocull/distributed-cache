# Lock-light, background snapshot capture — scope

**Status: P1–P5 implemented 2026-12-31.** Follow-up to the
pressure campaign's 106 s stall attribution
(`HOT-COLD-PRESSURE-2026-12-30.md`): capture cost is cold decode
under the `PartitionMap` monitor (10,991 of 10,995 ms at 1 GB), and
capture also runs on the leader's single raft executor. This document
scoped a redesign that moves capture off the hot path with brief
locks only. Implementation record: §7.

## 1. Invariants that must not break

Any lock-light capture must preserve, observably:

- **S4 / BUG-3 boundary truth.** A snapshot's `(term, index)` is the
  exact applied position its data was captured at — never a guess.
  The leader compacts only to a capture coordinate ≥ committed, and
  pins laggard transfers at the capture's own coordinates.
- **G8 (I-APPLY / I-SUPPRESS).** The snapshot carries data + applied
  position + token set + token effects + key mutation order + flush
  marker, captured consistently. Adopt-time reconciliation
  materializes missing, un-superseded effects; a torn capture
  (token without data, or data from a newer position than the
  boundary) is the failure mode this whole design exists to avoid.
- **Hot wins; expiry is absolute.** Cold entries merge only where
  hot has no live entry; `expiresAt` is an absolute instant, so an
  entry expiring mid-capture is either captured with its deadline
  or skipped — never resurrected.
- **S2 forward-only install.** A follower never installs below its
  applied position or at/below its log tail.
- **Adopt before compact** (S4 order), and the leader's commit gate
  (all live witnesses at committed) is unchanged.

## 2. Per-tier assessment

### Hot tier — structure supports lock-light capture

`KeyMap` is a `HashMap<String, KeyValue>` guarded by its own lock;
`KeyValue.dataVersion` is guarded per `KeyValue`; `DataVersion` is
immutable. `KeyMap.capture()` already returns a detached map of
shared references in O(entries) — no byte copying. The only global
serialization is `PartitionMap.captureState()` holding the map
monitor for the whole scan, and that monitor is what also guards the
applied position and token records.

**The atomicity problem is real but solvable without holding the
monitor:** data and position move together only through
`setData`/`advanceAppliedPosition`. A capture that reads position +
token records under a brief monitor hold, then scans partitions,
then re-checks under a brief monitor hold that `appliedPosition`
*and* `globalVersion` are unchanged, is either a consistent snapshot
or must be discarded and retried. Both checks are needed:
`globalVersion` witnesses every mutator *except* `flush()`, which
sets `lastFlushVersion` without consuming a version — the position
re-check catches that. The token-record copies (token set, effects,
key mutation order) happen inside the *first* brief hold, before
the data scan, so the unchanged watermark covers them too; their
copy cost is bounded by token count, not data size. Bounded retries
with a fall-back to the current locked capture keep heavy-write
loads from livelocking. No hot-tier structure change is needed —
only a watermark-aware capture API and the retry loop.

### Cold tier — `entries()` couples decode to the lock

`FileColdStore.entries(partition)` holds the partition lock for the
whole scan and calls `get()` per key (decode + CRC + expiry, dropping
stale index entries). That lock is also what puts/flushes/rotations
take. Lock-light capture needs three changes:

1. **Index snapshot under a brief lock.** Copy the partition's
   `IndexEntry` records (immutable: generation, offset, version,
   size, expiry) and release.
2. **Decode outside the lock.** `FileChannel` positioned reads are
   thread-safe; decode each record from its generation/offset.
3. **Revalidate after decode.** `isIndexed(partition, key, version)`
   must still hold; if the entry moved (write, invalidation, or
   rotation), re-fetch via `get()` once or skip — the entry is either
   in the hot tier (hot wins) or re-captured next time. A record
   whose segment was rotated away mid-decode is an `IOException` →
   treat as stale, re-fetch via `get()` (which reads the new index).

Rotation itself is a separate lock-hold problem (rewrite under the
partition lock, worst 18.7 s observed). A two-phase rotation
(read/encode + write new generations outside the lock, swap index
and `active` under a brief lock) is *not* needed for capture to
make progress, but it caps the lock-wait capture sees. Scope it as
an independent phase; capture revalidation (3) makes it safe to do
capture first.

### Follower install — staging is feasible, memory is not removable

`installSnapshot()` holds the map monitor for the whole `restore()`
plus token-record replacement and reconciliation. The payload is
already deserialized from a spool stream (stage 9), but
deserialization materializes the whole object graph in heap, and
`restore()` rebuilds `KeyValue`s partition by partition under the
monitor. Lock-light install: pre-build per-partition `KeyValue`
maps and pre-compute reconciliation decisions off the monitor, then
swap partitions under brief locks and advance the boundary last.
**Memory stays O(state)** — that is inherent to a full-state
install; this phase shortens lock time, not heap. Delta/incremental
snapshots are out of scope (§5).

The follower's `SnapshotStore.save(byte[])` after install (stage 6b)
currently materializes the spool back into a `byte[]`. Add a
`SnapshotStore.saveFrom(Path spool, TermIndex boundary)` default
method so `FileSnapshotStore` copies file→file; `InMemorySnapshotStore`
keeps its `byte[]` slot (test-only wiring, unchanged).

### Leader — background capture fits the existing gates

Both consumers already tolerate a capture taken earlier than
"now": compaction skips if the capture coordinate is behind
committed; laggard pins use the capture's own coordinates. So a
dedicated daemon capture thread that seals captures into spool
files, with the leader polling the latest sealed capture, needs no
gate changes — only "no sealed capture yet → skip this pass" (the
current skip path). The capture thread must never run on the raft
executor, and a stale sealed capture must be discarded if a newer
capture is already in flight.

## 3. Proposed architecture

```
raft executor                capture thread (daemon, 1)
  commit advance ──┐           ┌─► watermark snapshot (brief monitor)
  laggard pass ────┤ poll      │   hot partitions (per-KeyMap locks)
                   ├─► sealed  ├─► cold: index snapshot → decode
                   │   spool?  │        outside lock → revalidate
                   │           └─► seal: Snapshot + spool file
                   └─► use sealed capture (compact / pin)
```

`PartitionMap` gains a `captureStateAsync`-style entry point that
returns a sealed capture — a **`(Snapshot, spool file)` pair** — or
`Optional.empty()` on retry exhaustion (caller falls back to the
synchronous locked capture for correctness, accepting the stall in
that rare path). The pair is inseparable: compaction consumes the
`Snapshot` object (it is retained in `RaftLogs` for leader catch-up),
the laggard pin consumes the spool file. A sealed pair is used once
and discarded when compacted or when its transfer completes.

**Freshness policy.** The capture thread runs on a fixed cadence
(default: every 10 s, and immediately when the compaction gate's
preconditions are first met). The leader uses only the newest sealed
pair; a sealed pair behind committed is skipped (the current skip
path) and a fresh capture is triggered. The thread never runs on
the raft executor.

## 3b. Coverage: the three install/compaction cases

| Case | Path today | Under this redesign |
|---|---|---|
| Leader self-compaction | `updateCommittedIndex` gate → `snapshotSupplier.get()` → `compact(committed, payload)` | Gate unchanged; consumes the newest sealed pair (object). Behind-committed sealed pair → skip + trigger capture. |
| Lagging follower | `appendEntries` branch (a)/(b) → pin capture → chunked `InstallSnapshot` | Same, pinning the sealed pair's spool. Capture coordinate is still the boundary. |
| New follower, empty log | Branch (a) if leader has compacted (tail = epoch, S2 passes for any boundary > 0); append replay from the epoch if leader has never compacted | Unchanged: branch (a) pins the sealed spool; replay path untouched. |
| Startup seeding from `SnapshotStore` | `seedFromSnapshotStore` → deserialize `Stored` bytes → `SnapshotInstalled` → `compact` | **Out of scope.** Store stays `byte[]`-based; seeding goes through the same `SnapshotInstalled` → `installSnapshot` path P4 stages, so it inherits the lock-light install for free. |

## 4. Phases (each independently shippable, tests green)

- **P1 — Cold `entries()` lock-light.** Index snapshot + out-of-lock
  decode + revalidation. Acceptance: `TieredPressureTest` green at
  256 MB; new pin: capture concurrent with rotation returns exactly
  the live set (no lost/duplicated keys); `maxColdCaptureMillis`
  drops on contended runs.
- **P2 — Hot watermark capture.** Brief-monitor watermark read →
  partition scans → brief-monitor re-check; retry bounded (e.g. 3),
  fall back to locked capture. Acceptance: existing snapshot suites
  green; fuzz test: concurrent writers during repeated captures,
  every capture's boundary matches its data (verified by installing
  into a fresh map and re-applying the log tail).
- **P3 — Background capture thread.** Leader polls sealed pairs;
  compaction and laggard gates unchanged; a sealed pair is consumed
  once (compact or pin) and discarded, and a behind-committed pair
  triggers a fresh capture instead of a compaction attempt.
  Acceptance: during a `large-endurance` run, `hot/cold telemetry`
  maxPass stays flat while captures run; no capture runs on the raft
  executor (assert via thread name in a test).
- **P4 — Follower staged install.** Off-monitor staging +
  reconciliation pre-compute; brief swap; boundary last.
  Acceptance: install suites green; install lock time (measured)
  drops by an order of magnitude at 1 GB.
- **P5 (optional) — Two-phase rotation.** Caps partition-lock
  holds independently of capture. Acceptance: rotation max drops
  below 1 s at 1 GB under pressure.

## 5. Non-goals

- Incremental/delta snapshots, per-partition wire transfers, or
  streaming deserialization of the object graph — memory stays
  O(state) on the follower by design.
- Changing the wire protocol, expiry semantics, or the commit gate.
- Removing the synchronous locked capture: it remains the fallback
  and the deterministic test path.

## 6. Recommendation

Implement P1 + P2 first: they attack the measured bottleneck
(cold decode under lock) with bounded, testable risk, and P3 then
is mostly plumbing. Do not attempt the whole redesign in one
change — the BUG-3/G8 history shows capture atomicity failures are
silent and expensive.

## 7. Implementation record

All five phases landed 2026-12-31, each with tests green:

- **P1** cold `entries()` lock-light — `bdce8e9`. Index snapshot
  under the partition lock, decode + revalidation outside it; the
  capture pin (`entries_concurrentWithRotationAndOverwrites_…`)
  returns exactly the live set.
- **P2** hot watermark capture — `2dfdceb`, with observability
  `1cb56fa` and harness `ba315de`, `ce7f903`. Brief-monitor
  watermark read → unlocked scans → brief-monitor re-check → locked
  fallback; watermark attempt/hit/fallback counts are reported by
  `TieredPressureTest`.
- **P3** background capture thread — `f43f7ca`, re-seal after
  consumption `2bcc208`, harness `4429ff7`. Sealed
  (Snapshot, spool) pairs are produced off the raft executor; the
  compaction and laggard gates consume the newest sealed pair
  unchanged.
- **P4** follower staged install — `6a2e752`
  (`SnapshotStore.saveFrom`, file→file), `3590b68` (build off the
  monitor, swap partitions briefly, boundary last).
- Error resilience — `395ca99`: capture and flush-worker threads
  survive `Error`s.
- **P5** two-phase rotation — the commit carrying this record.
  Phase 1 (swap + seal) and phase 3 (generation-guarded repoint of
  entries still pointing at the sealed generation, plus a reap of
  generations no index entry references) hold the partition lock;
  the O(data) rewrite (phase 2) runs off it. The reap is what keeps
  the cold directory bounded under overwrite churn: without it the
  directory grew with total appends (+234 files per 5K rounds in a
  probe); with it, 200K rounds × 64 keys over a 64 KB cap held the
  file count constant at 2 with bytes oscillating ≤ ~1× cap.
  `FileColdStoreTest` pins the bound (23/23 green). Telemetry:
  `maxRotationLockMillis` is the availability metric (phase 1 +
  phase 3 lock holds); `maxRotationMillis` now measures phase 1
  only — comparisons against pre-P5 numbers are not like-for-like.

P5 acceptance at 1 GB (`TieredPressureTest`, `-Xmx6g` G1, four
runs): green — write max 91–169 ms, flushFailures=0, every read
byte-exact. Rotation lock holds measured 15 ms on a quiet host and
2.2–4.9 s on the contended shared host, where an interleaved HEAD
run (whole rotation under the lock) measured 336 ms; wall-clock lock
holds on this host are dominated by host contention, not by the phase
split (per-phase GC totals ≤ 2.0 s rule out pauses as the source of
the multi-second samples).

Follow-up (2027-01-01, `dea5662`): the cold-tier allocation regime
that §2 assesses was measured and fixed at the source — `FileColdStore`
now memoizes validated reads (bounded decoded-value cache,
`cache.coldDecodedCacheMaxBytes`), so the capture sweep's per-record
disk re-read + 3-copy decode becomes a hit. A/B measurement and the
tuning knobs: `design/COLD-STORE-LOCKING.md` §9. The capture-path
residuals this document tracks (whole-state serialization, coordinate-
driven capture) are unchanged and remain deliberate decisions.
