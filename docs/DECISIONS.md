# Architecture decision records

## ADR-0001: single Raft event loop with batched proposals

Status: accepted.

Context. Raft has one mutable state machine per node. Running ticks, peer
messages, proposals, and configuration changes in one loop avoids locks on the
term, log, and leader state. The cost is that every operation serializes behind
every other one.

Decision. Keep one event loop. Drain all pending proposals in one iteration,
append them in a batch, and broadcast once per peer. This preserves the simple
ownership model and amortizes the broadcast.

Consequences. The design is easy to reason about and has no data races in the
core. It is also the throughput ceiling: at 64 concurrent writers the loop
spends more time on replication and ticks than on proposals, and latency rises
sharply. A future version can split tick and replication into separate
goroutines or shard the proposal queue, at the cost of a more complex ownership
model.

## ADR-0002: segmented WAL with three fsync policies

Status: accepted.

Context. Durability and throughput trade directly. A single policy cannot serve
a laptop demo, a CI run, and a production deployment.

Decision. Implement `always`, `interval`, and `never` as a first-class CLI and
config option. Every record carries a CRC32C. The active segment is written
through a 1 MB buffered writer. Recovery truncates at the first bad checksum.

Consequences. `always` is safe and slow. `interval` is the default in the demo
because it keeps the write path responsive while bounding data loss to the
interval. `never` is for tests and ephemeral clusters. The WAL does not
implement concurrent fsync, so a very large interval can produce a long pause
when the timer fires.

## ADR-0003: read index for linearizable reads

Status: accepted.

Context. A leader can serve a read from its local store, but a stale leader
that does not know it was deposed could return an old value. Session
guarantees and leader leases are two common fixes.

Decision. Use read index. The leader records its commit index, confirms it with
a quorum through the normal heartbeat round, waits for the local apply to reach
that index, then reads. Followers forward reads or redirect.

Consequences. Reads cost one round trip to a quorum, which adds latency under
load. The guarantee does not depend on clock synchronization, which is more
portable than a lease. A lease could be added later for read-heavy workloads.

## ADR-0004: single-server membership changes

Status: accepted for 1.0.0.

Context. Joint consensus is the safer membership protocol, but it is also more
state and more code. Single-server changes are easier to implement and are safe
when the cluster is healthy and the new server catches up before the change
commits.

Decision. Implement add and remove one server at a time, with a catch-up step
and a safety check that the resulting configuration has a quorum.

Consequences. The implementation is small and testable. A failed catch-up
leaves the configuration unchanged, which is safe but can block an operator.
Joint consensus remains the right answer for automated elasticity and is the
next step.

## ADR-0005: forwarding as the default follower behavior

Status: accepted.

Context. A client can send a command to any node. The node can forward the
command to the leader, redirect the client with MOVED or ASK, or reject it.

Decision. Forward by default. Redirect mode is a flag for clients that want to
manage their own connections. Forwarding uses a small per-leader connection
pool.

Consequences. Clients need no cluster awareness. Forwarding adds a hop for
writes and reads sent to followers, which is visible in the benchmark when the
client does not discover the leader. Redirect mode answers faster but requires
client retry logic.

## ADR-0006: synchronous snapshots

Status: accepted for 1.0.0.

Context. A snapshot must capture the state machine at a log index. Doing it
without pausing the apply loop requires a copy-on-write store or a snapshot
transaction.

Decision. Build the snapshot synchronously on the leader. The apply loop is
paused while the store is encoded, then the snapshot is sent to followers.

Consequences. The code is simple and the snapshot is consistent. A large store
pauses the apply loop and delays client replies. The next step is an
incremental snapshot or a copy-on-write B-tree.

## ADR-0007: per-link TCP proxies for chaos testing

Status: accepted.

Context. A real network partition is hard to produce on loopback. Stopping a
process is a crash, not a partition, and a shared proxy cannot cut one link
without cutting others.

Decision. Give every ordered pair of nodes its own proxy. The test cluster's
`Proxy` hook receives `(from, to, realAddress)` and returns a proxy address.
Blocking a proxy closes live connections and refuses new ones.

Consequences. The harness can produce a 1-versus-2 partition, a
2-versus-1 partition, and transient message loss without touching the Raft
code. It creates N squared proxies, which is fine for three to five nodes and
would need a different design for a large cluster.
