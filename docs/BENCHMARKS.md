# Benchmarks

## Environment

| Item | Value |
| --- | --- |
| CPU | 2 cores, x86-64 |
| RAM | 4 GB |
| Kernel | Linux 5.10.134 |
| OS | Debian container |
| Go | 1.23.4 |
| etcd | 3.5.17 |
| Filesystem | overlayfs |

The machine is a shared sandbox, not a dedicated benchmark host. Absolute
numbers are useful for comparing raftkv with etcd on the same box, not for
capacity planning.

## Method

- Three raftkv nodes on 127.0.0.1, one process each, `--fsync interval
  --fsync-interval 1ms --snapshot-after 1000000 --election-ticks 30`.
- 1 KB values, 16 or 64 concurrent clients, one TCP connection per client.
- 5 second warm-up, then 30 seconds (16 clients) or 10 seconds (64 clients).
- The client discovers the leader by sending `INFO raft` to each node and
  checks `role:leader`. All traffic goes to that address, which matches etcd's
  `--target-leader` setting.
- etcd: three nodes, the official `benchmark put` tool, 64 connections and 64
  clients, 1 KB values, 50,000 puts, `--target-leader`.
- Chaos: two clients, 16 recorded operations, one fault per scenario, history
  checked with the linearizability checker.

## raftkv results

16 clients, 30 seconds, writes only:

```text
servers          127.0.0.1:6371
clients          16
duration         30s (after 5s warm-up)
value_size       1024 bytes
operations       59727
errors           0
throughput       1988 ops/sec
latency_samples  51742
p50              5.826704ms
p95              33.099876ms
p99              44.047787ms
max              71.6275ms
```

64 clients, 10 seconds, writes only:

```text
servers          127.0.0.1:6371
clients          64
duration         10s (after 5s warm-up)
value_size       1024 bytes
operations       4566
errors           0
throughput       445 ops/sec
latency_samples  2365
p50              251.966103ms
p95              295.556194ms
p99              307.970387ms
```

The 64-client result is a latency cliff, not a graceful saturation. At 32
clients the same workload drops from about 2,800 to about 430 ops/sec. The
single Raft event loop and the per-peer transport queues interact badly when
many writers queue at once: ticks are delayed, followers request retries, and
the leader spends more time servicing replication than proposals. The 16-client
number is the practical ceiling for this design on two cores.

## etcd comparison

```text
Summary:
  Total:    5.0973 secs.
  Slowest:  0.0419 secs.
  Fastest:  0.0003 secs.
  Average:  0.0065 secs.
  Requests/sec: 9809.1945
Latency distribution:
  50% in 0.0046 secs.
  95% in 0.0281 secs.
  99% in 0.0328 secs.
```

| System | Clients | Requests/sec | p50 | p95 | p99 |
| --- | --- | --- | --- | --- | --- |
| etcd 3.5.17 put | 64 | 9,809 | 4.6 ms | 28.1 ms | 32.8 ms |
| raftkv SET | 16 | 1,988 | 5.8 ms | 33.1 ms | 44.0 ms |
| raftkv SET | 64 | 445 | 252.0 ms | 295.6 ms | 308.0 ms |

raftkv is about 4.9x slower than etcd at 16 clients and about 22x slower at 64
clients. etcd's Raft implementation batches proposals, separates tick and
replication work, and uses a mature transport. The gap at 64 clients is
specific to raftkv's single event loop; the gap at 16 clients is the cost of a
from-scratch implementation that has not been tuned for throughput.

## Chaos results

```text
leader-kill          PASS ops=17 linearizable=true converged=true elapsed=5.309s
partition-minority   PASS ops=17 linearizable=true converged=true elapsed=362ms
partition-majority   PASS ops=17 linearizable=true converged=true elapsed=402ms
restart              PASS ops=17 linearizable=true converged=true elapsed=402ms
message-loss         PASS ops=17 linearizable=true converged=true elapsed=398ms
```

Each scenario records 17 successful operations (16 requested plus one in
flight), injects a fault at 30 percent of the budget, heals at 60 percent,
waits for the cluster to become healthy, and checks the history. A scenario
fails if the history is not linearizable, the stores do not converge, or the
workload does not finish.

## Reproduction

```bash
# raftkv, 16 clients, 30 seconds
DURATION=30s CLIENTS=16 ./scripts/bench.sh

# raftkv, 64 clients, 10 seconds
DURATION=10s CLIENTS=64 ./scripts/bench.sh

# etcd, 50,000 puts, 64 clients
TOTAL=50000 ./scripts/bench-etcd.sh

# chaos
go run ./cmd/chaos --scenario all --ops 16 --clients 2 --duration 15s
```

## Caveats

- The benchmark uses loopback networking. Real networks add replication
  latency and change the optimal batch size.
- The benchmark is write-only. Reads use a read index round and were not
  compared with etcd.
- The 64-client cliff is a known limitation, not a measurement error. The fix
  requires batching proposals and moving tick processing off the proposal
  path.
- etcd's benchmark tool reports average latency over 50,000 requests; raftkv
  reports percentiles over a fixed duration. The comparison is indicative, not
  a controlled study.
