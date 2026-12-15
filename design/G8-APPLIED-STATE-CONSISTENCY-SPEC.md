# G8 SPEC — Consistency of Applied State (close the residual HOLLOW-NODE STALE READ)

**Tier:** G8 (durability/consistency of applied state — the ceiling of the in-memory
contract). **Status:** CLOSED (GREEN, 2026-12-15) — implemented as options C + B + A
(one shared decision rule), fix `794dfc4`, RED→GREEN `cc7a7f7`; closeout
`endurance-extreme` GREEN (run 4's 3 wounds → 0). Postmortem §10.
**Closes:** defect #6 residual
(3 wounds in run 4; see `design/KNOWN-ISSUE-RESIDUAL-HOLLOW-NODE.md`).

**Hard constraints (non-negotiable):**
- **Do NOT** re-introduce the removed two-gate "LEADER-COMPLETENESS" watermark
  (postmortem §8.6) — a "once behind, always refuse" persistent refusal is a liveness bomb.
- **Do NOT** weaken the nemesis, the gate, or the checker. `negctl` must still hard-reject
  the stale-read shape and accept the valid history.
- Preserve **liveness**: elections must still terminate and the cluster must still make
  progress. The rule/mechanism may only make a hollow win *harder*, never block a fresh
  voter or a legitimate catch-up.
- Keep the defect #5 fix (snapshot boundary = capture coordinates) and the committed-index
  vote rule (`6cc3620`) intact — G8 is orthogonal to both and required *in addition*.

---

## 1. Problem (one paragraph)

A node can hold an idempotency **token** for a committed write while not holding that
write's **data**. It then (a) suppresses the write's re-application on token presence
(`StateMachineBridge.applyLog:147-155`) and (b) serves reads pinning the stale
`getData(key)` (`applyLog:196-198`). Run 4's 3 wounds (keys 83/84/98) are exactly this,
firing in a leader-rotation storm, with apply otherwise healthy (`appliedTokens` tracking
the log tail). The commit-index vote rule bounds *who may lead*; it cannot bound *what a
node's state machine holds*. G8 closes the state axis.

## 2. The invariant to establish and enforce

> **(I-APPLY)** On every node, at all times:
> `hasAppliedWriteToken(T)  ⇒  the state machine's data reflects the effect of the write
> whose idempotency token is T`.
>
> Equivalently, the suppression path is sound only if:
> **(I-SUPPRESS)** `applyLog` may skip a write entry W (token T) **iff**
> `getData(key(W))` already reflects W's effect. Otherwise it **must** apply W.

Today (I-APPLY) holds on the single-node apply path by construction (BUG-3 data-first,
token-second, `applyLog:157-169`) — but the **install/adopt** path
(`onSnapshotInstalled:107-130` → `adopt:264-287`) installs the sender's data and token set
as **independent** synchronized operations and never verifies (I-APPLY) for the adopted
set; and the **apply↔adopt interleaving** (two separate `setData`/`addAppliedWriteToken`
calls vs. two separate `restore`/`replaceAppliedWriteTokens` calls) can break it under the
storm's install/append overlap. G8 makes (I-APPLY) hold on **every** path that mutates the
applied state.

## 3. Root-cause candidates (the G8 RED→GREEN test must pin which fires)

- **(H1) apply↔adopt interleaving.** `applyLog` = `setData` (sync) → `addAppliedWriteToken`
  (sync); `adopt` = `restore` (sync) → `replaceAppliedWriteTokens` (sync) →
  `setAppliedPosition` (sync). An in-flight apply of W (token T) interleaving with an
  `adopt` whose data does not reflect W yields `data = pre-W` + `T ∈ tokens`. The `adopt`
  javadoc assumes "no in-flight applications"; the storm's install/append overlap stresses
  exactly that.
- **(H2) snapshot captured behind committed.** A leader whose *applied* position lags its
  *committed* position captures a payload missing a committed write W; an adopter that
  suppresses W (token present) but lacks its data serves the stale value. The vote rule
  does not check applied-vs-committed.
- **(H3) compaction/truncation before replay.** W committed, then compacted out of the
  adopter's log before it replays W, while a later snapshot supplies T without W's data —
  the adopter can never re-apply W (replay guard `index <= appliedIndex`) yet suppresses
  its retry (token present).

All three violate (I-APPLY)/(I-SUPPRESS) on the install/adopt + apply surface. The fix
targets the invariant, so it is robust to whichever interleaving is the true trigger.

## 4. Candidate designs (pick the minimal one that proves GREEN; prefer the least invasive that holds (I-APPLY) with no liveness cost)

**Option A — verify-on-adopt (adopt path enforces I-APPLY).** After
`restore(data)` + `replaceAppliedWriteTokens(tokens)`, reconcile: for every token T in the
adopted set whose write is NOT reflected in the adopted data (and whose log entry is no
longer re-applicable, i.e. `index <= boundary`), either (a) drop T from the set (so a retry
re-applies W) or (b) materialize W's effect. This makes the adopted state satisfy (I-APPLY)
by construction. *Pros:* local, no liveness cost, directly targets (I-APPLY). *Cons:* needs
a faithful "is T reflected in the data" predicate (see §5).

**Option B — atomic adopt (close the H1 interleaving).** Make the adopt's
`restore` + `replaceAppliedWriteTokens` + `setAppliedPosition` a single critical section
that is mutually exclusive with `applyLog`'s `setData` + `addAppliedWriteToken` (one shared
guard across both, or move both to the mailbox thread and assert no in-flight apply). This
prevents an apply from landing a token whose data was just overwritten by an adopt. *Pros:*
removes the race. *Cons:* if the true trigger is H2/H3, this alone is insufficient.

**Option C — suppression guard (I-SUPPRESS in applyLog).** In `applyLog`, when
`hasAppliedWriteToken(T)` is true, do **not** blindly skip: verify `getData(key)` reflects
the entry's effect (value/version); if it does not, **apply** the entry instead of
suppressing. This is the most direct enforcement of (I-SUPPRESS) and is robust to H1/H2/H3
because it re-materializes any suppressed-but-missing write at the moment it is (re)applied.
*Pros:* single choke point, robust to all three hypotheses, no persistent state, no liveness
cost (it only *adds* an apply that was wrongly skipped). *Cons:* the "reflects the effect"
predicate must be correct (see §5) — a false negative degrades to today's behavior (safe),
a false positive re-applies a superseded write (must be gated on the entry's own
value/version, not just key presence).

**Option D — durability of applied state (the true ceiling).** Persist the applied state
(data + token set + position) atomically so a fresh incarnation re-acquires a *consistent*
state, removing the in-memory re-acquisition divergence at the source. *Pros:* the
fundamental fix named in postmortem §8.4 ("durability of applied state across restarts —
the ceiling of the in-memory contract"). *Cons:* the largest change (disk persistence,
crash-recovery, atomic flush); highest risk; likely a follow-on campaign **after** A/B/C
prove the invariant can be held in-memory.

**Recommended sequencing:** implement **Option C** (suppression guard) as the primary fix
— it is the minimal, liveness-safe, hypothesis-robust enforcement of (I-SUPPRESS) — with
**Option B** (atomic adopt) layered on to remove the H1 race if the test shows it, and
**Option A** (verify-on-adopt) if the adopt path is the trigger. Treat **Option D**
(durability) as the follow-on campaign only if A/B/C do not close the defect. This is the
least-invasive path that (a) upholds (I-APPLY)/(I-SUPPRESS), (b) has no liveness cost, and
(c) is not the §8.6 watermark shape.

## 5. The "reflects the effect" predicate (the crux — get this right)

Options A and C both need a correct predicate `reflects(key, entry) ⇒ bool`: does the
current `getData(key)` already reflect this specific write entry? Requirements:
- It must be **entry-specific** (value + version + key), not just "key present" — a key
  rewritten to a *different* value after W does NOT reflect W, and re-applying W there
  would be a correct re-materialization only if W is the latest committed effect; gate on
  the entry's own version/value, not mere presence.
- A **false negative** (say "no" when it does) must degrade safely to re-applying the entry
  (idempotent, at worst a redundant apply) — never to serving a stale value.
- A **false positive** (say "yes" when it does not) is the failure mode — it must be
  impossible by construction (compare the entry's exact `DataVersion` value/version against
  the stored one).
- It must be evaluated under the same synchronization as the read it guards.

> **Design question to resolve in the RED→GREEN phase:** is the idempotency token the
> right suppression key, or should suppression be keyed on the (key, version) the entry
> writes? The token is a property of the *logical* write; the (key, version) is the
> *effect*. (I-SUPPRESS) is about the effect. Prefer the effect.

## 6. Test plan (RED→GREEN, the acceptance path)

1. **Unit RED→GREEN (`raftcache-server`), the discriminator.** A test that:
   - (R) constructs the (I-APPLY)-violating state — a token T present with `getData(key)`
     NOT reflecting T's write — and asserts that (a) a suppressed re-apply of W is **not**
     served stale, and (b) the invariant holds after an adopt of such a snapshot. This
     reproduces the wound in-process (no cluster) and must be **RED pre-fix, GREEN
     post-fix**.
   - Covers each of H1/H2/H3 to the extent expressible: an apply↔adopt interleaving, an
     adopt of a snapshot whose token set is not reflected in its data, and a
     compact-then-adopt where the entry is below the boundary.
   - Pins liveness: a fresh voter still rubber-stamps a non-empty candidate; a legitimate
     catch-up is not refused (no §8.6 regression).
2. **Existing suites stay GREEN:** full `raftcache-server` suite; full reactor `mvn test`
   (BUILD SUCCESS). The committed-index vote rule pins (`RaftNodeBehaviorCommittedVoteRuleTest`,
   6 tests) must remain GREEN.
3. **`negctl` PASS** (the gate is intact — stale-read counterexample `:valid? false`, valid
   history `:valid? true`).
4. **Closeout re-run (ground truth):** `endurance-extreme` per
   `design/KNOWN-ISSUE-RESIDUAL-HOLLOW-NODE.md` §5. **GREEN** = `:linearizability
   {:valid? true}`, `:failures []`, zero `:fail`. **RED** = record the failing keys +
   the (I-APPLY)-violating pairs, quantify vs run 4's 3, and revisit the option choice.

## 7. Acceptance criteria (all must hold)

- (I-APPLY)/(I-SUPPRESS) hold on every path that mutates applied state (apply, adopt,
  replay), proven by the RED→GREEN unit test.
- Full `raftcache-server` + full reactor GREEN; `negctl` PASS; vote-rule pins GREEN.
- `endurance-extreme` closeout re-run **GREEN** (zero WGL, zero `:fail`) on a fresh cluster
  with the G8 image.
- No liveness regression (elections terminate; fresh voters and catch-up are not blocked);
  not the §8.6 watermark shape; nemesis/gate/checker untouched.

## 8. Out of scope (this campaign)

- Raising the register surface / rate beyond `endurance-extreme` (the higher-stress
  campaign comes after G8 is GREEN).
- Changing the in-memory contract to on-disk durability (Option D) **unless** A/B/C fail to
  close the defect — that is a separate, larger campaign.
- Any change to the nemesis, the gate, or the checker.

## 9. Risks

- **Predicate correctness (§5):** the dominant risk. A wrong `reflects` predicate either
  re-applies superseded writes (linearizability in the other direction) or degrades to
  today's stale-read behavior. Mitigate with the false-negative-safe / false-positive-
  impossible requirements and entry-specific comparison.
- **Interleaving coverage (H1):** if the true trigger is a race not captured by the unit
  test, the closeout re-run is the backstop. Prefer the hypothesis-robust Option C.
- **Liveness:** any added refusal/suppression must be provably liveness-safe (only *adds*
  a correct apply, never a persistent refusal). The §8.6 history is the warning.

## 10. References

- `design/KNOWN-ISSUE-RESIDUAL-HOLLOW-NODE.md` (the exact issue + repro recipe).
- `design/ENDURANCE-EXTREME-WGL-POSTMORTEM-2026-12-14.md` §8 (vote rule), §8.6 (rejected
  watermark), §9 (run-4 closeout).
- `design/JEPSEN.md` defect #6 closeout.
- `raftcache-server/.../lib/data/StateMachineBridge.java`,
  `raftcache-server/.../lib/data/PartitionMap.java` (invariant sites).
