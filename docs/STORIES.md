# Stories

Status is Done only when the named test passes. Test names refer to files in
`internal/` and `cmd/`.

## E1: Consensus and replication

### Story 1.1: elect a leader
As an operator, I want three nodes to elect one leader without manual
intervention so that the cluster can accept writes.

Acceptance criteria:
- Given three started nodes, when the cluster is healthy, then exactly one
  node reports `role:leader`.
- When the leader is stopped, a new leader is elected within the election
  timeout plus catch-up.

Tests: `TestElectSingleLeader`, `TestLeaderFailover`,
`TestFollowerRedirectsWhenLeaderStops`.

### Story 1.2: replicate a write to every node
As a client, I want a write acknowledged by the leader to appear on every
follower so that a node restart does not lose data.

Acceptance criteria:
- Given a SET on the leader, when the reply is OK, then every node's store
  eventually returns the value.
- Given a follower restart, when it catches up, then its store matches the
  leader.

Tests: `TestReplication`, `TestRestartRecoversLog`,
`TestThreeNodesReplicateAndForward`.

### Story 1.3: keep the log safe across a partition
As an operator, I want a minority partition to block commits and a majority
partition to keep serving so that the cluster never acknowledges a write that
a later leader can overwrite.

Acceptance criteria:
- Given a 1-versus-2 partition, when the minority proposes, then the write is
  not acknowledged.
- Given the majority side, when it proposes, then the write commits and is
  visible after healing.
- After healing, every node has the same value for the test key.

Tests: `TestPartitionMajorityKeepsWorking`, `TestTermSafetyAfterPartition`,
chaos `partition-minority` and `partition-majority`.

### Story 1.4: compact the log with snapshots
As an operator, I want snapshots to bound log growth so that a long-running
cluster does not consume unbounded disk.

Acceptance criteria:
- Given more unapplied entries than the snapshot threshold, when compaction
  runs, then the snapshot index advances and entries below it are removed.
- A follower that is behind receives the snapshot and resumes replication.

Tests: `TestSnapshotAndCompact`.

### Story 1.5: add and remove members safely
As an operator, I want to add and remove nodes without losing quorum.

Acceptance criteria:
- Given a three-node cluster, when a fourth node is added, then it catches up
  and participates in elections.
- When a node is removed, the remaining voters form a quorum and the cluster
  stays available.

Tests: `TestMembershipAddRemove`.

### Story 1.6: serve linearizable reads on followers
As a client, I want a read on any node to return the latest committed value.

Acceptance criteria:
- Given a write on the leader, when a follower receives a GET, then it
  forwards the read and returns the committed value.
- In redirect mode the follower answers MOVED with the leader address.

Tests: `TestReadIndexOnFollower`, `TestRedirectModeMovedAndAsking`.

## E2: Storage and recovery

### Story 2.1: recover a torn WAL
As an operator, I want a crash during a WAL append to leave a readable log.

Acceptance criteria:
- Given a WAL with a torn final record, when it is reopened, then the torn
  record is discarded and all earlier records are returned.
- Recovery rejects a record with a bad checksum.

Tests: `TestRecoveryTruncatesTornRecord`, `TestRecoveryRejectsBadChecksum`.

### Story 2.2: honor the fsync policy
As an operator, I want to choose durability versus throughput.

Acceptance criteria:
- With `always`, an acknowledged write is on disk.
- With `interval`, fsync happens on the configured timer.
- With `never`, no fsync is issued.

Tests: `TestSyncAlways`, `TestSyncInterval`, `TestSyncNever`.

### Story 2.3: expire keys
As a client, I want TTL keys to disappear.

Acceptance criteria:
- Given SET with EX 1, when the sweep runs after expiry, then GET returns nil
  and DBSIZE decreases.

Tests: `TestTTLExpiry`, `TestSweepBatch`.

## E3: Protocol and client behavior

### Story 3.1: parse RESP2
As a client, I want pipelined commands and bulk payloads to parse correctly.

Acceptance criteria:
- Given a pipeline of SET and GET, when the server reads it, then it replies
  in order.
- Oversized bulk or array lengths are rejected.

Tests: `TestReadCommand`, `TestPipeline`, `TestLimits`, fuzz seeds.

### Story 3.2: support the command set
As a Redis client, I want the common commands to behave as expected.

Acceptance criteria:
- SET with NX, XX, EX, PX, and KEEPTTL has Redis semantics.
- INCR and DECR reject non-integer values.
- MGET and MSET preserve key order.
- INFO reports server, raft, clients, stats, store, transport, and memory
  sections.

Tests: `TestSetOptions`, `TestIncrDecr`, `TestMGetMSet`, `TestInfoSections`.

### Story 3.3: forward or redirect on followers
As a client, I want a follower to either relay my command or tell me where the
leader is.

Acceptance criteria:
- In forwarding mode a follower returns the leader's reply.
- In redirect mode a follower returns MOVED while the leader is fresh and ASK
  after the election timeout.
- A node that remembers itself as leader but has stepped down returns
  TRYAGAIN instead of redirecting to itself.

Tests: `TestThreeNodesReplicateAndForward`,
`TestRedirectModeMovedAndAsking`, `TestFollowerRedirectsWhenLeaderStops`.

## E4: Operations and observability

### Story 4.1: run from a single binary
As an operator, I want one binary with flags for every setting.

Acceptance criteria:
- `--id`, `--data-dir`, `--listen`, `--raft-listen`, repeated `--peer`,
  `--fsync`, `--redirect`, and TLS flags are accepted.
- SIGINT and SIGTERM trigger a graceful shutdown.

Tests: manual demo script and `cmd/raftkv` build.

### Story 4.2: inspect the node
As an operator, I want INFO and COMMAND DOCS to answer questions without a
separate metrics stack.

Acceptance criteria:
- INFO raft includes role, term, leader, commit, applied, election timeout,
  peers, and snapshot index.
- INFO server includes version, node ID, role, client address, uptime, and
  redirect mode.

Tests: `TestInfoSections`, `TestRedirectModeMovedAndAsking`.

## E5: Verification and performance

### Story 5.1: prove linearizability under faults
As a maintainer, I want the chaos harness to fail when a history is not
linearizable.

Acceptance criteria:
- All five scenarios pass with a linearizable history and converged stores.
- A deliberately stale history is rejected by the checker.

Tests: chaos `all`, `TestCheckRejectsStaleValue`,
`TestCheckRejectsImpossibleRead`.

### Story 5.2: measure and compare
As a maintainer, I want a reproducible benchmark and an etcd comparison.

Acceptance criteria:
- `scripts/bench.sh` reports throughput, p50, p95, p99, and errors.
- `scripts/bench-etcd.sh` reports the etcd put result on the same machine.
- `docs/BENCHMARKS.md` contains the raw output and the environment.

Tests: manual benchmark run, results in `docs/BENCHMARKS.md`.
