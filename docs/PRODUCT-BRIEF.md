# Product brief: raftkv

## Problem

Small teams need a replicated key-value store with a protocol their tools
already speak, but the common answer is to run Redis with Sentinel or etcd
with a JSON gateway. Redis Sentinel does not give linearizable reads by
default, and etcd does not speak RESP. Both hide the consensus mechanics that
determine what happens when a node dies or the network splits.

raftkv makes those mechanics the product. It implements Raft directly, keeps
a WAL with an explicit durability policy, and serves RESP2 so existing Redis
clients and load generators work without an adapter.

## Target users

- Engineers learning or teaching distributed consensus who want a codebase
  small enough to read and modify.
- Teams that need a three-to-five node replicated KV store on their own
  hardware and can operate Go binaries.
- Authors of chaos and consistency tests who need a real system with an
  injectable network.

## Jobs to be done

1. Run a cluster in one command on a developer machine.
2. Tolerate a leader crash and a minority network partition without losing an
   acknowledged write.
3. Let a client write on any node and read its own write from any node.
4. Prove linearizability on a recorded history, not just assert it.
5. Measure the cost of the design against etcd on the same machine.

## Scope

Raft with leader election, replication, snapshots, and membership changes; a
segmented WAL with checksums and three fsync policies; a B-tree store with
TTL; RESP2 with the commands listed in `docs/API.md`; forwarding and redirect
modes; optional mutual TLS; a per-link partition proxy; a linearizability
checker; and a benchmark client.

## Non-goals

Redis Cluster slot routing, multi-key transactions, Lua scripting, pub/sub,
and a built-in service discovery mechanism. The cluster is configured from a
static peer list and membership changes are explicit.

## Success metrics

- Every chaos scenario passes with a linearizable history and a converged
  store.
- A leader crash recovers within one election timeout plus the catch-up time.
- A 16-client write workload sustains at least 1,500 ops/sec with p99 under
  50 ms on the reference machine.
- Unit and integration coverage stays above 65% for the consensus, WAL, and
  protocol packages.
- The benchmark result is reproducible from `scripts/bench.sh` and includes
  the etcd comparison.

## Assumptions

- Nodes run on a trusted network unless TLS is enabled. Peer authentication
  is mutual TLS, not a token.
- Clocks are loosely synchronized. Raft does not depend on wall-clock time,
  but INFO reports uptime and leader age.
- The store fits in memory for snapshots. A multi-terabyte store needs a
  different snapshot strategy.

## Risks

- The single Raft event loop is a throughput ceiling under high concurrency.
  The 64-client benchmark documents this.
- Single-server membership changes are safe but can block on a slow learner.
- Snapshots are synchronous and pause the apply loop.
- The linearizability checker is exponential in overlapping operations and
  is capped at 24 operations per history.

## Release criteria for 1.0.0

All stories in `docs/STORIES.md` are Done with a passing test. `go test
./... -race` is clean. All five chaos scenarios pass. The benchmark and etcd
comparison are recorded with the environment and raw output. The README quick
start was executed end to end.
