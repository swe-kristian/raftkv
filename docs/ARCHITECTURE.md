# Architecture

## Context

raftkv is a clustered key-value store. A client connects to any node over
RESP2. Writes are serialized through Raft; reads are served by the leader after
a read index round. A chaos harness and a benchmark client are first-class
users of the same node assembly that production uses.

```text
 RESP2 client
      |
      v
 +---------+     propose      +-------------+     AppendEntries    +-----------+
 | server  |----------------->| raft node   |-------------------->| transport |
 | RESP2   |<-----------------| event loop  |<--------------------| per-peer  |
 +---------+   reply by req   +-------------+     peer messages    | queues    |
      |                         |          |                       +-----------+
      | read index / apply      |          | apply entries              |
      v                         v          v                             v
 +---------+             +-----------+  +-----------+              +-----------+
 | store   |<------------| executor  |  | WAL       |              | peer      |
 | B-tree  |             | results   |  | segments  |              | raft node |
 +---------+             +-----------+  +-----------+              +-----------+
```

## Components

### raft (internal/raft)

A single event loop receives ticks, peer messages, proposals, read requests,
and configuration changes. It owns the log, the term and vote, the leader
state, and the snapshot state. Proposals are drained in batches so one run
loop iteration can append several entries and broadcast one AppendEntries per
peer. The apply goroutine takes committed entries from a queue, applies them
to the state machine, and resolves waiters.

The log is a slice of entries with a snapshot index and term. A snapshot
captures the store state and the last included index. The node truncates
entries below the snapshot after installing it.

### WAL (internal/wal)

The WAL is a set of segments. Each record has a length, a CRC32C, a type, and
a payload. The active segment is written through a 1 MB buffered writer. The
fsync policy is always, interval, or never. Recovery reads each segment,
verifies checksums, and truncates at the first torn record. The manifest
records the live segment list so a crash during a roll is recoverable.

### Store (internal/store)

The store is a B-tree keyed by byte string. Values carry an expiry time. A
sweep loop removes expired keys in bounded batches. The store is only touched
by the apply goroutine and the read path after a read index wait, so it needs
no internal locking beyond its own tree mutex.

### RESP server (internal/server)

The server accepts TCP connections, parses RESP2, and dispatches commands.
Read-only commands call `ReadIndex`, wait for the applied index, and read the
store. Writes are encoded with a request ID and proposed to Raft. The apply
loop publishes the reply under that ID; the proposing connection takes it. In
forwarding mode a follower relays the command to the leader over a pooled
connection. In redirect mode it answers MOVED or ASK.

### Transport (internal/transport)

Each peer has a bounded outgoing queue and a persistent connection with
reconnect. `Send` never blocks the Raft loop; if a queue is full it drops the
oldest message and records the drop. The peer's writer frames messages with a
length prefix. The listener accepts inbound connections and feeds them to the
Raft step function.

### Chaos harness (cmd/chaos)

The harness creates one TCP proxy per ordered pair of nodes through the
`testcluster.Proxy` hook. A proxy can block, which closes live connections and
refuses new ones, or heal. Clients record call and return timestamps for every
successful operation. The checker enumerates total orders of those operations
that respect real time and checks every GET against the value the order
implies. The search is capped at 750,000 expansions and 24 operations.

## Consistency and failure model

- Writes are linearizable because the leader only acknowledges a proposal after
  the entry is committed and applied. A leader that loses a quorum cannot
  commit, and a new leader cannot overwrite a committed entry because of the
  term and log matching rules.
- Reads are linearizable on the leader through read index: the leader records
  its commit index, confirms it with a quorum, waits for the local apply to
  reach that index, then reads. A follower forwards the read or redirects.
- A minority partition cannot commit. A majority partition continues to
  commit. When the partition heals, the minority catches up through
  AppendEntries or a snapshot.
- A crashed node recovers its WAL and snapshot, rejoins as a follower, and
  receives the missing entries.

## Security

RESP2 has no authentication in 1.0.0. Deploy it on a trusted network or enable
TLS with a CA that signs every node certificate. The TLS configuration requires
and verifies client certificates on both the peer and client listeners. The
chaos harness uses plaintext loopback and is not a deployment tool.

## Performance model

The write path costs one Raft proposal, one local WAL append, one broadcast to
each peer, and one apply. The read path costs one read index round and one
local read. The single event loop is the throughput ceiling: every proposal,
tick, and peer message passes through it. The benchmark at 16 clients sustains
about 2,000 writes per second on two cores; at 64 clients the per-peer queues
and the event loop interact badly and latency rises sharply.

## ADR index

- ADR-0001: single Raft event loop with batched proposals.
- ADR-0002: segmented WAL with three fsync policies.
- ADR-0003: read index for linearizable reads.
- ADR-0004: single-server membership changes instead of joint consensus.
- ADR-0005: forwarding as the default follower behavior.
- ADR-0006: synchronous snapshots in 1.0.0.
- ADR-0007: per-link TCP proxies for chaos testing.
