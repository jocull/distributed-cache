# Distributed Cache Repository — Consolidated TODO List

**Generated:** 2026-11-27  
**Test Suite Status:** 495 tests green (0 failures, 1 pre-existing skip)  
**Baseline:** `finish` branch at commit `6219424` / `e99b869`

---

## Summary

All major features from the signed-off work plan are implemented and tested. The only remaining items are explicitly deferred by user decision or awaiting direction.

| Category | Count | Items |
|----------|-------|-------|
| ✅ Completed | 13 | DELETE, TTL/EXPIRE, Pre-Vote, Snapshots, Wire codec, Network transport, Membership, etc. |
| ⏸️ Deferred (user-directed) | 2 | Disk spill store, Repartitioning |
| ❓ Needs direction | 1 | Phase 6 priority vs. declare MVP complete |

---

## Active Work Items (Needs Direction)

### [HIGH] Phase 6: Repartitioning Support

**Description:** Add ability to dynamically add/remove shards from the cluster with consistent-hash migration.

**Current State:** Not started. Phase 5 implements partitioned storage but without shard management.

**Required Implementation:**
- Consistent hashing for partition ownership mapping
- Shard add API: assign new partitions, migrate data if needed
- Shard remove API: migrate partitions, update membership
- Data rebalancing strategy during cluster evolution
- Migration safety (no data loss, version continuity)

**Dependencies:** None beyond current codebase

**Test Evidence Needed:** Unit tests for hash mapping, integration tests for add/remove scenarios

---

## Deferred Items (User-Approved)

### [DEFERRED] #2 Spill to Disk Store

**Description:** Move expired/unneeded data from memory to a consistent durable store on disk.

**Current State:** Defered by user 2026-11-20: *"skip it for now, it's for later"* (Follow-up #2 in SCOPE.md)

**Rationale:** 
- Per-entry TTL is already implemented (commit f8e901d)
- User explicitly deferred disk eviction as "for later"
- In-memory cache focus is current priority

### [DEFERRED] Phase 6 Repartitioning (Alternative Path)

**Description:** Same as Active Work Items above — user has not prioritized this yet.

**Rationale:** 
- SCOPE.md explicitly marks Phase 6 as "not started"
- User needs to decide: implement now or mark MVP complete?

---

## Completed Features (Reference Only)

All items below are implemented, tested, and closed. No action required.

### Core Features

| Feature | Commit | Tests Green | Status |
|---------|--------|-------------|--------|
| DELETE over Raft | `40700d0` | 213 | ✅ |
| TTL / EXPIRE | `f8e901d` | 232 | ✅ |
| Pre-Vote | `f35e60d` | 242 | ✅ |
| Snapshots / Log Compaction | `47d9f9f` → `stage 6(b)` | 320 | ✅ |

### Infrastructure & Wire

| Feature | Commit | Tests Green | Status |
|---------|--------|-------------|--------|
| Protocol Buffers Wire Codec | `94ce636` → `1780c32` | 464 | ✅ |
| SocketChannelMiddleware (Network Transport) | `7a7eb1f` → `f9b2fde` | 267+ | ✅ |
| disconnectFrom API | 2026-11-24 | - | ✅ |

### Protocol Extensions

| Feature | Commit | Tests Green | Status |
|---------|--------|-------------|--------|
| Membership Join (leader-driven) | `e25073b`+ | - | ✅ |
| Catch-up on Join | `93d87de`+ | - | ✅ |
| Member Leave (`removeMember`) | `155cd34` | - | ✅ |

### Behavioral Fixes & Hardening

| Fix | Commit | Tests Green | Status |
|-----|--------|-------------|--------|
| Up-to-date election rule | `6b33a9c`+ | 189+ | ✅ |
| Vote denial doesn't burn vote | `77638bd` | 195 | ✅ |
| Leader counts own log for quorum | - | 213+ | ✅ |
| Single-node self-election | - | 163+ | ✅ |

### Test Suite Growth

| Milestone | Total Tests | Notes |
|-----------|-------------|-------|
| Baseline (start) | 152 | Before Signed-off plan |
| DELETE landing | 213 | +13 tests |
| TTL/EXPIRE | 232 | +19 tests |
| Pre-Vote | 242 | +10 tests |
| Phase 3 Network Stages A-D | 267 → 320 | +4 stages |
| Membership complete | 495 | All join/leave scenarios |

---

## Decision Required

### Question: What is the priority for remaining work?

**Option A: Implement Phase 6 (Repartitioning)**
- Proceed with consistent hashing and shard management
- Treat as next development phase after network features
- Timeline: TBD based on user bandwidth

**Option B: Declare MVP Complete**
- All core distributed cache functionality delivered
- Disk eviction (#2) is explicitly deferred
- Repartitioning (Phase 6) can be tackled later or by another engineer
- Focus shifts to maintenance, documentation, or new features

**Option C: Defer Both, Shift Focus**
- Skip repartitioning and disk spill
- Pursue other directions (e.g., client API improvements, monitoring, etc.)
- Requires user to specify alternative priorities

---

## Next Steps

1. **Review this TODO list** against current repository state
2. **Confirm or adjust** the deferred/completed categorization
3. **Provide direction** on Phase 6 priority (Options A/B/C above)
4. **Once decided**, I can:
   - Begin Phase 6 implementation, OR
   - Update documentation to mark MVP complete, OR
   - Explore alternative directions

---

## File Cleanup Recommendations

Based on evaluation, consider archiving/removing:

- ❌ `design/REMOTE-CLIENT-A-EMBEDDED-SHIM.md` → marked as rejected, kept for record
- ❌ `MEMBERSHIP.md` → superseded by STAGE_SUMMARY.md (per commit 8ec3a5c)
- ✅ All other design docs are current or historical records

**Recommendation:** Keep all documentation except obviously stale planning artifacts.

---

## Verification Commands

```bash
# Verify test suite status
cd C:\Users\james\Projects\distributed-cache
mvn -o -B test

# Expected output:
# Tests run: 495, Failures: 0, Errors: 0, Skipped: 1
```

---

*This TODO list was generated by analyzing all markdown documentation in the repository and cross-referencing with commit history. All evidence citations point to specific commits or test runs.*
