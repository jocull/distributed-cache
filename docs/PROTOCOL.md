# RaftCache wire protocols

Two protocols, both protobuf over gRPC (HTTP/2), each defined by one schema in `raftcache-proto/src/main/proto`:

| Protocol | Package | Schema | Who speaks it |
|---|---|---|---|
| Peer | `raftcache.peer.v1` | `raftcache/peer/v1/peer.proto` | Nodes of one cluster, to each other |
| Client | `raftcache.client.v1` | `raftcache/client/v1/client.proto` | Applications, to any node |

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

## Errors in the client protocol

Outcomes the application handles are fields of the response: `ConditionFailed`, `TooLarge`, `SessionExpired`, `StaleRequest`. Routing and availability problems are gRPC status codes, with an `ErrorDetail` (binary protobuf) in the `raftcache-error-bin` trailer:

| Status | `ErrorDetail.code` | Meaning | Client action |
|---|---|---|---|
| `FAILED_PRECONDITION` | `NOT_LEADER` | This node is not the leader; `leader_id` and `leader_address` name it when known | Retry at the leader |
| `UNAVAILABLE` | `NO_LEADER`, `SHUTTING_DOWN` | No leader right now, or this node is stopping | Retry with backoff, possibly elsewhere |
| `UNAVAILABLE` | `OUTCOME_UNKNOWN` | The write was proposed, but this node lost track of whether it applied: a new leader overwrote its log entry, or a snapshot covered it | Retry with the **same** session and sequence number |
| `RESOURCE_EXHAUSTED` | `OVERLOADED` | Backpressure: too many uncommitted writes or pending reads | Retry with backoff |
| `INVALID_ARGUMENT` | `INVALID_REQUEST` | The request can never succeed (bad key, oversized value, bad session numbers) | Don't retry |
| `DEADLINE_EXCEEDED` | none | The deadline passed; a write may or may not have applied | Retry with the **same** session and sequence number |

A write whose outcome is unknown is safe to retry only with its session and sequence number: the cache then applies it at most once and returns the original result. Without a session, a retried write may apply twice.

## Peer streams

- One stream per direction per pair of nodes. Raft messages are one-way, so a stream carries no acknowledgements. Raft already tolerates loss, duplication and reordering, so a sender that can't keep up **drops** messages instead of queueing without bound (backpressure), and Raft's own retries recover.
- **Frame limit.** The largest message carries at most `RaftConfig.maxPayloadBytes()` of payload: a single command (`maxProposalBytes`, 8 MiB by default), an append batch (`maxAppendBytes`, 1 MiB), or a snapshot chunk (`maxSnapshotChunkBytes`, 1 MiB). The transport's inbound limit is that plus `RaftConfig.MESSAGE_OVERHEAD_BYTES`, and messages over it are rejected.
- **Validation at the boundary.** Every decoded message is checked before it reaches the Raft core: ids match the stream's `Hello`, numbers are in range, entries are contiguous and start right after `prev_log_index`, entry terms never exceed the message term, and snapshot chunks lie inside the snapshot. A message that fails is dropped and counted, and the core never sees it. The core's own assertions stay as they are: they catch bugs in the core, and a node that trips one should stop.
- **Security.** Peers authenticate each other with mutual TLS. A node accepts peer streams only from certificates issued by the cluster's CA.
