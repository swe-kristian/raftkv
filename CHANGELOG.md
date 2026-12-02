# Changelog

All notable changes to raftkv are documented here. The format follows Keep a
Changelog 1.1 and the project uses Semantic Versioning.

## [1.0.0] - 2026-12-01

### Added

- Raft consensus with leader election, log replication, snapshots, log
  compaction, single-server membership changes, and read-index reads.
- Segmented WAL with CRC32C checksums, always, interval, and never fsync
  policies, torn-write recovery, and segment truncation.
- B-tree key-value store with TTL expiry.
- RESP2 server with GET, SET, DEL, EXISTS, KEYS, TYPE, EXPIRE, TTL, PERSIST,
  INCR, DECR, MGET, MSET, DBSIZE, FLUSHDB, INFO, COMMAND DOCS, PING, ECHO,
  and QUIT.
- Follower forwarding and MOVED/ASK redirect mode.
- Optional TLS with mutual authentication on both listeners.
- Chaos harness with per-link TCP proxies, five fault scenarios, and a
  linearizability checker.
- RESP2 benchmark client with leader discovery and latency percentiles.
- Three-node demo and benchmark scripts, Dockerfile, CI workflow, and
  documentation.

### Known limitations

- Throughput drops above 32 concurrent writers because the Raft event loop and
  transport queues become the bottleneck.
- Membership changes are single-server, not joint consensus.
- Snapshots are synchronous and pause the apply loop.
- RESP2 has no authentication.
