# Operations

## Deployment

Run one `raftkv` process per node. A minimal three-node cluster on one host:

```bash
raftkv --id 1 --data-dir /var/lib/raftkv/1 \
  --listen 0.0.0.0:6371 --advertise 10.0.0.11:6371 \
  --raft-listen 0.0.0.0:7001 --raft-advertise 10.0.0.11:7001 \
  --peer 2=10.0.0.12:7002\|10.0.0.12:6372 \
  --peer 3=10.0.0.13:7003\|10.0.0.13:6373
```

Repeat for nodes 2 and 3. Every node must list every other node. The local
node is added automatically from `--id`, `--advertise`, and `--raft-advertise`.
Use a process supervisor that sends SIGTERM on stop; the node drains client
connections and closes the WAL.

## Configuration

| Flag | Default | Meaning |
| --- | --- | --- |
| `--id` | 1 | Cluster node ID. Unique and non-zero. |
| `--data-dir` | `./data` | WAL, snapshots, and store. |
| `--listen` | 127.0.0.1:6379 | RESP2 listen address. |
| `--advertise` | `--listen` | Address used in MOVED and ASK. |
| `--raft-listen` | 127.0.0.1:7000 | Peer protocol listen address. |
| `--raft-advertise` | `--raft-listen` | Peer protocol advertise address. |
| `--peer` | none | Other member as `id=raftAddr\|clientAddr`. Repeat per peer. |
| `--redirect` | false | Answer MOVED and ASK instead of forwarding. |
| `--fsync` | always | `always`, `interval`, or `never`. |
| `--fsync-interval` | 20ms | Interval for the interval policy. |
| `--tick` | 100ms | Raft tick interval. |
| `--election-ticks` | 10 | Election timeout in ticks. |
| `--heartbeat-ticks` | 1 | Heartbeat interval in ticks. |
| `--snapshot-after` | 10000 | Unapplied entries that trigger compaction. |
| `--tls-cert` | none | PEM certificate for both listeners. |
| `--tls-key` | none | PEM private key. |
| `--tls-ca` | none | PEM CA; enables mutual TLS on peers and clients. |
| `--log-level` | info | `debug`, `info`, `warn`, or `error`. |

Production advice: set `--advertise` and `--raft-advertise` to addresses that
other nodes can reach, use `--fsync always` for durable writes, and put the
data directory on a filesystem that honors fsync. Keep `--tick` at 100ms and
`--election-ticks` at 10 for a local network; raise both for a WAN.

## TLS

Create a CA and issue one certificate per node with the node's DNS name or IP
in the SAN. Pass the same `--tls-ca` to every node. Both the peer and client
listeners require a client certificate signed by that CA, so a RESP client
needs a certificate too. The chaos harness and demo script use plaintext.

## Backup and restore

A consistent backup requires the node to stop or a snapshot to be taken while
the apply loop is paused. For a cold backup:

1. Stop the node with SIGTERM.
2. Copy the data directory.
3. Restart the node.

For a online backup, copy the WAL segments and the store snapshot while the
node is running, then verify the copy by opening it in a scratch node. The WAL
checksums detect a torn copy. Do not copy the directory while a segment is
being rolled; stop the node or use a filesystem snapshot.

To restore, place the copied directory at `--data-dir` and start the node with
the same ID and peer list. It replays the WAL, loads the snapshot, and rejoins.

## Monitoring

`INFO` has seven sections: server, raft, clients, stats, store, transport, and
memory. Key fields:

- `role`: leader or follower.
- `leader_id`, `leader_addr`: current leader.
- `term`, `commit_index`, `applied_index`: Raft progress.
- `snapshot_index`, `log_bytes`: log health.
- `commands_processed`, `forwarded_commands`, `redirects_issued`,
  `pipelined_commands`, `expired_keys`: traffic.
- `connected_clients`, `total_connections_received`: connections.
- `peer_messages_dropped`: transport queue drops.

Scrape `INFO` from each node and alert when `applied_index` lags
`commit_index` by more than the snapshot threshold, when `role` is follower on
all nodes for longer than two election timeouts, or when
`peer_messages_dropped` grows.

## Failure runbook

- No leader: check that a quorum of nodes can reach each other on the peer
  ports. Check `INFO raft` for term churn. A minority partition cannot elect.
- Writes fail with TRYAGAIN: the leader changed during the write. Retry the
  command. The client should retry idempotent writes and check the result of
  non-idempotent ones.
- A node does not rejoin: check that its advertised address is reachable, that
  its data directory is writable, and that its WAL is not corrupt. The log
  reports checksum failures on startup.
- Latency spikes: check `log_bytes` and `snapshot_index`. A large snapshot
  pauses the apply loop. Increase `--snapshot-after` or reduce the store size.
- Throughput drops: check the client count. The single event loop saturates
  above roughly 32 concurrent writers on two cores. Use fewer connections or
  wait for the batching work described in the limitations.

## Upgrade

Stop each node in turn, replace the binary, and restart. A node with a newer
binary must still speak the same Raft wire format. The format is versioned in
`internal/raftpb`; a change requires a coordinated rollout. Do not upgrade a
minority of nodes to an incompatible format.

## Security

RESP2 has no AUTH command in 1.0.0. Bind to a private interface, enable TLS
with mutual authentication, and do not expose the client port to the internet.
The peer port should be reachable only from cluster members.
