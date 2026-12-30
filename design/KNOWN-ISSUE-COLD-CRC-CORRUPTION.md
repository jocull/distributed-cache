# KNOWN ISSUE — Cold-tier CRC corruption is silently dropped, not healed (OPEN)

**Status:** OPEN (documented 2026-12-29; detection added, no fix).
`FileColdStore.get` validates every cold read (size, CRC-32, key, version,
expiry) and drops a bad record's index entry with a WARN — but nothing
above it reacts. The node keeps serving, and a cold-only entry whose
record is corrupt reads as absent until the node rebuilds. The intended
direction (below) is fail-closed: a node that detects cold corruption
steps down / halts / reboots and lets the quorum re-derive state. Not
implemented; do not "fix" this by serving the record anyway or by
weakening the validation.

## 1. TL;DR

The cold tier is a cache, not a durability mechanism
(`HOT-COLD-TIERING.md` §1/§4/§5), so a corrupt cold record cannot lose
an acknowledged write *permanently* — the Raft log/snapshot can rebuild
it. But on a live node, once an entry has been demoted, the cold record
is its only local copy. If that record fails validation (CRC mismatch,
truncation, key/version/expiry mismatch against the index), the read
returns a miss and the index entry is dropped: the value is gone from
this node until a restart or snapshot install re-derives it. The node
does not know it is serving a degraded state.

## 2. Current behavior (verified)

- `FileColdStore.readRecord` (`FileColdStore.java:434`) collapses every
  validation failure to `Optional.empty()`; `get` then removes the index
  entry and logs a WARN (added `8889059`). Rotation likewise skips bad
  records when compacting.
- `PartitionMap.getData` / `promoteCold` treat the miss as absent; no
  event, no counter, no escalation. Nothing distinguishes "key never
  existed" from "key's cold record is corrupt".
- Ground truth: `FileColdStoreTest#corruptRecord_isAMissNotABadServe`
  (flip one payload byte → miss, index entry dropped, no exception).

## 3. Why fail-closed, and what the fix should look like

A corrupt cold record is evidence the local disk tier cannot be trusted.
Serving from a tier with known-corrupt records risks serving wrong
bytes for other keys whose corruption has not yet been detected. The
safe direction is the same one G8 takes: degrade liveness, never
correctness.

Proposed (undecided details in parentheses):

1. **Detect**: `FileColdStore` reports validation failures upward —
   a counter plus an error hook / `IllegalStateException` family on the
   read path, not just a WARN. (Threshold: any single failure vs. N in a
   window — a single bad record may be bit rot on one file; repeated
   failures mean the tier is untrustworthy.)
2. **React**: the owning node steps down from leader (if leader) and
   halts or reboots, discarding its cold tier on restart (§5) and
   re-deriving state from the quorum via log replication / snapshot
   install. (Halt vs. reboot: reboot reuses the existing discard-on-open
   path; halt leaves the node out until an operator restarts it.)
3. **Never**: serve a CRC-failed record, mark the entry "absent" as if
   it were a delete, or auto-repair from a second local copy — there is
   no second copy; the only source of truth is the Raft log/snapshot.

## 4. Non-goals

- No durability for the cold tier (F2's separate concern).
- No background scrubber that "repairs" records in place: a scrub can
  detect, it cannot reconstruct bytes the log may have compacted past.

## 5. References

- Format + validation: `raftcache-server/.../lib/data/FileColdStore.java`
  (`readRecord`, `get`), `design/HOT-COLD-TIERING-P1.md` §3.
- Model + discard-on-open: `design/HOT-COLD-TIERING.md` §§1, 3, 5.
- Detection log added in `8889059`.
