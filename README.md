# raftkv

raftkv is a distributed key-value store written in Go. It implements Raft from
scratch, keeps a write-ahead log with configurable durability, serves the RESP2
protocol that Redis clients speak, and ships with a fault-injection harness that
checks every recorded history for linearizability.

Version 1.0.0. Author: Kristian Raymund A. Espedido. License: Apache-2.0.

## Why it exists

The goal was to build the parts of a consensus store that usually stay hidden
behind a library: leader election, log replication, snapshot installation,
membership changes, WAL recovery, and the client protocol. The result is small
enough to read in an afternoon and complete enough to run a three-node cluster
on a laptop, kill the leader, partition the network, and verify that clients
never observe a torn history.

## Quick start

Requires Go 1.23 or newer.

```bash
git clone https://github.com/swe-kristian/raftkv.git
cd raftkv
make build
./scripts/demo.sh
```

The demo starts three nodes on loopback:

| Node | RESP | Raft |
| --- | --- | --- |
| 1 | 127.0.0.1:6371 | 127.0.0.1:7001 |
| 2 | 127.0.0.1:6372 | 127.0.0.1:7002 |
| 3 | 127.0.0.1:6373 | 127.0.0.1:7003 |

Any RESP2 client works. With `redis-cli`:

```bash
redis-cli -p 6371 SET demo hello
redis-cli -p 6372 GET demo
redis-cli -p 6373 INFO raft
```

A write sent to a follower is forwarded to the leader. A read sent to a
follower is also forwarded, because the leader waits for a read index before
reading the state machine. Run a node with `--redirect` to get MOVED and ASK
replies instead.

To run a single node without the demo script:

```bash
go run ./cmd/raftkv \
  --id 1 --data-dir /tmp/raftkv-1 \
  --listen 127.0.0.1:6371 --raft-listen 127.0.0.1:7001
```

## What is implemented

- Raft: persistent term, vote, and log; randomized election timeouts; leader
  election; heartbeats; AppendEntries with nextIndex backtracking; commit index
  advancement; term safety checks; snapshots with install, truncate, and
  restore; log compaction; single-server membership add and remove; read index
  for linearizable reads.
- Storage: segmented WAL with CRC32C per record, always, interval, and never
  fsync policies, torn-write recovery, segment truncation, and replay. A
  B-tree keyed store sits on top and supports TTL expiry.
- Protocol: RESP2 parser with pipelining, GET, SET with EX/PX/NX/XX/KEEPTTL,
  DEL, EXISTS, KEYS, TYPE, EXPIRE, TTL, PERSIST, INCR, DECR, MGET, MSET,
  DBSIZE, FLUSHDB, INFO, COMMAND DOCS, PING, ECHO, and QUIT. Followers forward
  writes and reads to the leader, or answer MOVED and ASK in redirect mode.
- Transport: static peer discovery from flags, configurable listen and
  advertise addresses, optional TLS with mutual authentication.
- Chaos harness: per-link TCP proxies that can block traffic between any pair
  of nodes, kill and restart, message loss, and a linearizability checker over
  the recorded client history.
- Tooling: a benchmark client that discovers the leader and reports p50, p95,
  p99, throughput, and errors.

## How it works

A client command arrives on a RESP2 connection. Reads take a read index from
the leader, wait for the state machine to apply it, then read the local store.
Writes are encoded with a request ID, proposed to Raft, replicated to a
quorum, and applied by the executor. The executor publishes the reply under the
request ID, which wakes the waiting connection. Followers forward commands to
the leader over a pooled RESP connection.

Raft runs as a single event loop that handles ticks, peer messages, proposals,
read requests, and configuration changes. The WAL is segmented and checksummed;
each record carries its length and a CRC32C so a torn write is detected and
truncated at recovery. Snapshots are installed through the normal Raft message
path and truncate the log below the snapshot index.

The chaos harness puts one TCP proxy between every ordered pair of nodes. A
partition blocks the relevant proxies, which closes live connections and
refuses new ones. Clients record the call and return time of every successful
operation. After the fault heals, the harness enumerates total orders of those
operations that respect real time and checks every GET against the value the
linearization implies.

## Measured results

All numbers below were measured on the sandbox used to build this release:
2 CPU cores, 4 GB RAM, Linux 5.10, Go 1.23.4. The full method and raw output
are in `docs/BENCHMARKS.md`.

Three-node cluster, 1 KB values, writes only, 30 seconds after a 5 second
warm-up:

| Clients | Throughput | p50 | p95 | p99 | Errors |
| --- | --- | --- | --- | --- | --- |
| 16 | 1,988 ops/sec | 5.8 ms | 33.1 ms | 44.0 ms | 0 |
| 64 | 445 ops/sec | 252.0 ms | 295.6 ms | 308.0 ms | 0 |

etcd 3.5.17 on the same machine, three nodes, 1 KB values, 64 clients, 50,000
puts: 9,809 requests/sec, average 6.5 ms, p95 28.1 ms. raftkv is slower by
roughly 4.9x at 16 clients and by 22x at 64 clients. The 64-client drop is a
known limitation: the Raft run loop and the per-peer transport queues become
the bottleneck above roughly 32 concurrent writers, and the extra queueing
shows up as a latency cliff rather than a graceful saturation. The cause and
the fix path are documented in `docs/DECISIONS.md` and `docs/BENCHMARKS.md`.

Chaos scenarios, 16 recorded operations per run, two clients:

| Scenario | Linearizable | Converged |
| --- | --- | --- |
| leader-kill | yes | yes |
| partition-minority | yes | yes |
| partition-majority | yes | yes |
| restart | yes | yes |
| message-loss | yes | yes |

## Project layout

```
cmd/raftkv/          node binary
cmd/raftkv-bench/    RESP2 benchmark client
cmd/chaos/           fault-injection harness
internal/raft/       Raft state machine, log, snapshot, membership
internal/raftpb/     wire encoding for Raft messages and entries
internal/wal/        segmented WAL and recovery
internal/store/      B-tree keyed store with TTL
internal/resp/       RESP2 reader and writer
internal/respclient/ small RESP2 client
internal/server/     RESP2 server, command table, forwarding
internal/transport/  peer transport with reconnect and queues
internal/testcluster/ in-process cluster used by tests and chaos
internal/chaos/      linearizability checker and partition proxy
docs/                product brief, architecture, stories, QA, benchmarks
```

## Development

```bash
make test        # unit and integration tests
make race        # the same tests under the race detector
make chaos       # all five fault scenarios
make bench       # 16-client, 30-second benchmark
make build       # raftkv, raftkv-bench, and chaos binaries
```

`go vet ./...` and `gofmt -l .` are clean. The CI workflow runs the same
commands on every push.

## Known limitations

- Throughput drops sharply above 32 concurrent writers. The single Raft event
  loop and the per-peer transport queues are the bottleneck; batching
  proposals and moving tick processing off the proposal path are the next
  steps.
- Membership changes are single-server add and remove, not joint consensus.
  A failed catch-up leaves the cluster configuration unchanged, which is safe
  but blocks the change until the operator retries.
- Snapshots are built synchronously on the leader. A large state machine can
  pause the apply loop while a snapshot is encoded.
- TLS is supported but not exercised in the chaos harness.
- The benchmark compares writes with etcd's `put` benchmark. Reads use a read
  index round and are not part of the etcd comparison.

## License

Apache-2.0. See `LICENSE`. Third-party notices are in `NOTICE` and
`THIRD_PARTY.md`. The project is maintained by Kristian Raymund A. Espedido.
