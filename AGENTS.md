# Project instructions

## Build and verification

- JDK 17+, Maven: `mvn package`, `mvn test`.
- The full suite includes soak + chaos and is long. For a change scoped to one module, run that module's tests instead: `mvn test -pl raftcache-core`.
- Live smoke: `bin/demo3nodes.sh` — 3-node cluster, journey, leader kill, clean teardown.

## Wire contract

- `raftcache-core/src/main/proto/wire.proto` is the compatibility contract; field numbers are frozen.
- Never edit the generated protobuf Java (`target/generated-sources/`); change the `.proto` and let the build regenerate.
- Add new fields; don't renumber, reuse, or repurpose existing ones.

## Design docs

- `design/` holds the specs and postmortems — the record of intent. Read the relevant spec before changing an area it covers.
- Flag-gated behavior (e.g. READ-INDEX) and documented residual defects are deliberate decisions, not bugs to fix. Don't flip defaults or remove flags.

## Consistency invariants

- Strongly consistent reads; no acknowledged write is ever lost, even on node failure.
- Don't trade either away for simplicity or performance. An exception is an explicit decision, recorded in `design/`.

## Comments

Keep code comments short, human-looking, and concise:

- Prefer no comment when the code already says what it does.
- When a comment is needed, explain *why*, not *what* — one line at most, more only for genuinely tricky logic.
- Write like a note to yourself: plain, direct, no filler, no restating the API.
- Avoid comments that describe behavior tied to current implementation details — they go stale. Stale comments are worse than none.
- No block headers, "TODO" walls, or commented-out code. Delete it or fix it.

## Commit messages

- Subject: one human line in the repo's voice — what changed, no filler. A short area or feature prefix when useful (`docs:`, `raft:`, `READ-INDEX A1:`); no conventional-commits boilerplate, no emoji, no `Co-Authored-By` or bot trailers.
- Body: optional, and only when it adds — why, the evidence, how it was verified (suite results, gate outcomes).
- Detailed is fine; padded isn't. If the subject plus two sentences says it, stop there.
