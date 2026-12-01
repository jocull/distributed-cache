# RaftCache wire protocols

Three protocols, all protobuf over gRPC (HTTP/2), each defined by one schema in `raftcache-proto/src/main/proto`:

| Protocol | Package | Schema | Who speaks it |
|---|---|---|---|
| Peer | `raftcache.peer.v1` | `raftcache/peer/v1/peer.proto` | Nodes of one cluster, to each other (peer port) |
| Client | `raftcache.client.v1` | `raftcache/client/v1/client.proto` | Applications, to any node (client port) |
| Admin | `raftcache.admin.v1` | `raftcache/admin/v1/admin.proto` | Operators, the CLI, and nodes joining or leaving (client port, cluster certificate required) |

Log entries and snapshots inside the peer protocol carry the cache's own binary encoding (`CacheCodec`, format byte 1, and the snapshot format 2 in `CacheStateMachine`). Those formats are part of the replicated state, so they change only through a new format byte that every node understands before any node writes it.

## Versioning

- **The package version is the major version.** `v1` never changes incompatibly. An incompatible change goes into a new package (`raftcache.peer.v2`) served next to the old one for at least one release, so a rolling upgrade always has a version both sides speak.
- **The peer protocol also negotiates.** Every peer stream starts with a `Hello` that carries the sender's supported range (`min_protocol_version`..`max_protocol_version`), the cluster id, and both node ids. The receiver closes the stream with `FAILED_PRECONDITION` if the ranges don't overlap, the cluster id differs, or the stream reached the wrong node. The negotiated version is the highest both speak. This file's schema is version 1.
- **The client protocol has no handshake.** New fields are optional for clients, and a server that doesn't know a field ignores it.

## Compatible changes (allowed within a version)

- Adding a field with a new number. Old readers ignore it, so the field must have a safe default: zero, false or empty must mean "the old behavior".
- Adding a message, an RPC or a `oneof` alternative. Readers that don't know an alternative see the `oneof` as unset and must treat that as "unknown outcome" (clients) or drop the message (peers), never as success.
- Adding an enum value. Readers map unknown values to the `*_UNSPECIFIED` zero value.
- Renaming a field (the wire uses numbers), but not in a way that changes its meaning.

## Incompatible changes (need a new version)

- Removing or renumbering a field, or reusing an old number. A removed field's number and name go in `reserved`.
- Changing a field's type, except between protobuf's documented compatible pairs, and never between signed and unsigned or between `sint`/`int` encodings.
- Changing what a value means, such as the unit of `ttl_ms` or what a version number refers to.
- Moving a field into or out of a `oneof`.

## Golden vectors

`raftcache-proto/src/test/resources/golden` holds one pair of files per case: `NAME.textproto`, a message in protobuf text format whose first line names its type (`# proto-message: raftcache.peer.v1.PeerFrame`), and `NAME.bin`, that message's encoding.

Every implementation, in every language, must pass two checks:
1. Decoding each `.bin` gives exactly the message its `.textproto` describes.
2. Encoding that message gives bytes that decode back to the same message. Byte-for-byte equality is required only where the implementation offers deterministic serialization: Java, and protoc's C++ encoder, reproduce every vector exactly.

The vectors cover every peer message type, a negative `rejected_index` (a 10-byte varint), compare-and-set on an absent key (an `optional` field set to zero, which must differ from unset), and every client result. A `.bin` is never rewritten: changing one means the wire format changed. To add a case, write the `.textproto` and run `mvn -pl raftcache-proto test -Dgolden.write=true`.

## Membership and discovery

- **The address book is replicated.** Every configuration entry in the log (`Membership`) lists the voters and learners and, in `members`, each member's advertised peer address, client address, and `added_at`: the log index of the change that added it. So every node, and every client that asks, sees the same members at the same addresses, and the configuration needs no other source of truth. The `members` field was added to `peer.v1` compatibly: an older reader ignores it.
- **Member ids are `name#incarnation`.** The name is the node's configured, stable name; the incarnation is new on every process start (48 random bits), because a process that lost its memory must never vote under an id that voted before. Of two members with the same name, the one with the larger `added_at` is the newer incarnation; once it is a voter, the leader removes the older one. That is the only automatic removal.
- **Discovery.** `Cache.Topology` (client API, any node, no certificate) returns the members that node knows, their client addresses, whether each votes, the leader it knows and its term. A client starts from any address and follows `NOT_LEADER` redirects. An answer from a follower may lag the leader's view; of two answers, the one with the higher term is fresher.
- **Joining.** A new node asks seeds for `Admin.Members` (any node answers from its own view), which also gives it the members' peer addresses so it can answer the leader as soon as replication starts. It then sends `Admin.Join` with its id and advertised addresses to any member; the call follows redirects to the leader. The leader adds it as a learner and answers once a committed configuration has it as a voter (the leader promotes learners within 8 entries of the commit index). Join is idempotent for one id. It is refused with `INVALID_ARGUMENT` unless the id is `name#incarnation` and both addresses are `host:port` (or `[ipv6]:port`), since only a running process's own id can ever catch up and be promoted.
- **Leaving and removal.** `Admin.Leave` asks the receiving node to leave: it hands leadership over if it leads, sends `Admin.Remove` for itself to the leader, waits for the removal to commit, then stops. `Admin.Remove` (leader only, follows redirects) removes any member, answers when the removal commits, refuses the last voter, and warns when it leaves an even number of voters or no spare voter. A member removed while it runs stops replicating at once and so never sees the change; after a while without a leader it asks the members and seeds it knows for `Status` and `Members`, and stops if the leader of its cluster (the responder is the leader it names, in a term at least its own) has a committed configuration without it. A follower's or an older leader's view is never enough, since it may predate this node's addition.

## Admin API

On the client port. With TLS, every admin call must present a client certificate that the port's trust store (the cluster CA) verifies; otherwise it fails with `UNAUTHENTICATED`. There are no finer-grained roles. Errors use the client protocol's `ErrorDetail` trailer; leader-only calls on a follower fail with `NOT_LEADER` naming the leader's client address.

| RPC | Where | What |
|---|---|---|
| `Status` | any node | role, term, indexes, state (`JOINING`, `MEMBER`, `LEAVING`, `STOPPED`), cache size; with `include_state_digest`, a SHA-256 of the state machine (replicas at the same `applied_index` must match) |
| `Members` | any node | the configuration as this node sees it, with addresses, `added_at`, and match indexes when it leads |
| `Join` | leader | add a learner; answers when it is a promoted voter |
| `Leave` | the leaving node | leave the cluster and stop |
| `Remove` | leader | remove a member that can't leave by itself |
| `TransferLeadership` | leader | hand leadership to a voter, or the most caught-up one |
| `Snapshot` | any node | compact this node's log now |
| `SetLimits` | leader | change cache limits through the log, so every replica changes together |

## Errors in the client protocol

Outcomes the application handles are fields of the response: `ConditionFailed`, `TooLarge`, `SessionExpired`, `StaleRequest`. Routing and availability problems are gRPC status codes, with an `ErrorDetail` (binary protobuf) in the `raftcache-error-bin` trailer:

| Status | `ErrorDetail.code` | Meaning | Client action |
|---|---|---|---|
| `FAILED_PRECONDITION` | `NOT_LEADER` | This node is not the leader; `leader_id` and `leader_address` name it when known | Retry at the leader |
| `UNAVAILABLE` | `NO_LEADER`, `SHUTTING_DOWN` | No leader right now, or this node is stopping. The request was not applied: it was never proposed, or its entry lost to another leader's | Retry with backoff, possibly elsewhere |
| `UNAVAILABLE` | `OUTCOME_UNKNOWN` | The write was proposed, but this node lost track of whether it applied: a snapshot covered its entry, or the node stopped first | Retry with the **same** session and sequence number |
| `RESOURCE_EXHAUSTED` | `OVERLOADED` | Backpressure: too many uncommitted writes or pending reads | Retry with backoff |
| `INVALID_ARGUMENT` | `INVALID_REQUEST` | The request can never succeed (bad key, oversized value, bad session numbers) | Don't retry |
| `DEADLINE_EXCEEDED` | none | The deadline passed; a write may or may not have applied | Retry with the **same** session and sequence number |

A write whose outcome is unknown is safe to retry only with its session and sequence number: the cache then applies it at most once and returns the original result. Without a session, a retried write may apply twice. How clients route, retry and report outcomes is specified in [CLIENT.md](CLIENT.md).

## Peer streams

- One stream per direction per pair of nodes. Raft messages are one-way, so a stream carries no acknowledgements. Raft already tolerates loss, duplication and reordering, so a sender that can't keep up **drops** messages instead of queueing without bound (backpressure), and Raft's own retries recover.
- **Frame limit.** The largest message carries at most `RaftConfig.maxPayloadBytes()` of payload: a single command (`maxProposalBytes`, 8 MiB by default), an append batch (`maxAppendBytes`, 1 MiB), or a snapshot chunk (`maxSnapshotChunkBytes`, 1 MiB). The transport's inbound limit is that plus `RaftConfig.MESSAGE_OVERHEAD_BYTES`, and messages over it are rejected.
- **Validation at the boundary.** Every decoded message is checked before it reaches the Raft core: ids match the stream's `Hello`, numbers are in range, entries are contiguous and start right after `prev_log_index`, entry terms never exceed the message term, and snapshot chunks lie inside the snapshot. A message that fails is dropped and counted, and the core never sees it. The core's own assertions stay as they are: they catch bugs in the core, and a node that trips one should stop.
- **Security.** Peers authenticate each other with mutual TLS. A node accepts peer streams only from certificates issued by the cluster's CA, and **a peer's certificate must name it**: a `Hello` from `name#incarnation` is refused unless `name` is a DNS name in the sender's certificate, and a node connecting to a peer verifies the receiver's certificate against the peer's name, whatever address it reached it at. Without this, any holder of a cluster certificate could claim any id.
