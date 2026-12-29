# Hot/cold tiering P2 — PartitionMap wiring (spec)

**Status:** P2 implementation. Parent: `HOT-COLD-TIERING.md` (§§2–3, §6);
store: `HOT-COLD-TIERING-P1.md`. P2 wires the P1 `ColdStore` into the
state machine, flag-gated and default OFF. It adds no wire types, no
protocol change, and no eviction policy — demotion is an explicit
`PartitionMap.demote(key)` primitive that P3's byte-budget background
demoter will call.

**One-line scope.** A tiered `PartitionMap` (optional `ColdStore`, `null`
= pre-P2 behavior exactly): hot-miss reads promote, writes/expire/persist
promote-or-invalidate, delete/flush clear both tiers, capture/install read
through both tiers — plus `NodeMain` opt-in via `-Dnode.hotCold.*`.

## 1. Decisions

- **Promotion under the map monitor, on hot miss only.** The hot-hit path
  stays lock-free; on a miss, the fetch-and-install runs inside
  `synchronized (this)` with a hot re-check, mutually exclusive with
  `demote` and every synchronized mutator. This closes the race where a
  promotion installs a stale cold version after a demote's flush.
- **Promotion leaves a cold shadow.** Installing hot does not invalidate
  the cold index entry. The cold copy is then always ≤ the hot version
  (writes invalidate it), so capture/keys hot-wins deduplication is
  correct and a later demote simply overwrites it. Single-copy strictness
  was rejected: it needs the same lock anyway and buys nothing the
  hot-wins rule does not already give.
- **Writes never go cold-only.** `setData` installs hot, then invalidates
  the cold copy. `expireData`/`persistData` promote first (a cold-only
  entry becomes hot, then mutates hot) and invalidate after a successful
  mutation. `deleteData` deletes hot and invalidates cold, reporting
  deleted if either tier held a live copy. `flush` and `restore` (full
  replacement) call `coldStore.invalidateAll()` — an installed state is
  hot-only, per the parent §6 placement decision.
- **Capture reads through both tiers, hot wins.** `capture()` /
  `captureState()` merge cold entries (expiry re-checked against the
  map's clock) under the hot entries. `captureState` runs under the map
  monitor, so promotion/demotion cannot interleave mid-capture.
- **Keys/SCAN enumerate both tiers without promoting.** `keys()` unions
  hot `liveKeys` with `coldStore.entries(...)` keys (deduplicated — a
  promoted key has a cold shadow). `scan` inherits this via `keys()`.
- **Expiry is map-clock authoritative.** `FileColdStore` gained an
  injectable `Clock` (system by default); promotion and capture
  re-check `isExpired(mapClock.millis())` regardless, so a store built
  with a different clock cannot resurrect an entry the map considers dead.
- **Demotion is flush-first, event-free.** `demote(key)` (synchronized)
  reads the live hot entry, `ColdStore.put`s it (forced — the P1 flush
  confirmation), and only then drops the hot copy via a silent
  `KeyMap.removeEntry`. A failed flush leaves the hot copy untouched and
  propagates. Absent, expired, or untiered → `false`. No
  `DeleteDataEvent`/`SetDataEvent`: demotion is not a mutation.
- **Node wiring, default OFF.** `NodeMain` builds a `FileColdStore` only
  when `-Dnode.hotCold.enabled=true` **and** `-Dnode.hotCold.dataDir` is
  set; enabled-without-dir warns and keeps the in-memory map (the
  election-timeout flag precedent). The store is closed in teardown
  after the cache, before the raft manager. `Main` (in-process cluster)
  stays untiered.

## 2. Tests — `PartitionMapTieringTest` (12)

Demote→read promotion (and re-demote); write-after-demote invalidates
cold and re-demotes the new version; delete of a cold-only entry and of a
promoted entry (shadow cleared); expire/persist/ttlMillis on cold-only
entries against a pinned clock; flush clears cold; capture + captureState
include cold entries with their versions; installSnapshot lands hot and
clears the target's cold tier; keys enumerate hot+cold exactly once;
demote of absent/expired/untiered is `false`.

## 3. Deferred (P3)

Byte budget (heap fraction), high/low watermarks, idle/size-weighted
candidate selection, last-access stamps on `KeyValue`, bounded flush
queue, and the background demotion thread — §10–§11 of the parent doc.
The queue will batch `ColdStore.put`s; until then demotion is
synchronous and forced per entry.
