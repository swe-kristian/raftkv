# RESP2 API

raftkv speaks RESP2 (Redis Serialization Protocol version 2). A client sends
an array of bulk strings and receives a RESP value. Pipelining is supported:
send several commands, then read the same number of replies.

## Connection

Default port is 6379. The server accepts plaintext or TLS, depending on the
`--tls-cert` and `--tls-key` flags. There is no AUTH command in 1.0.0.

## Commands

| Command | Arity | Flags | Behavior |
| --- | --- | --- | --- |
| GET key | 2 | readonly | Returns the value or nil. |
| SET key value [EX s] [PX ms] [NX\|XX] [KEEPTTL] | -3 | write | Sets a value with optional expiry and existence conditions. |
| DEL key [key ...] | -2 | write | Deletes keys and returns the count. |
| EXISTS key [key ...] | -2 | readonly | Counts how many keys exist. |
| KEYS pattern | 2 | readonly | Returns keys matching a glob pattern. |
| TYPE key | 2 | readonly | Returns `string` or `none`. |
| EXPIRE key seconds | 3 | write | Sets a TTL. |
| TTL key | 2 | readonly | Returns the remaining TTL, -1, or -2. |
| PERSIST key | 2 | write | Removes the TTL. |
| INCR key | 2 | write | Increments an integer value. |
| DECR key | 2 | write | Decrements an integer value. |
| MGET key [key ...] | -2 | readonly | Returns values in key order. |
| MSET key value [key value ...] | -3 | write | Sets several keys. |
| DBSIZE | 1 | readonly | Returns the number of keys. |
| FLUSHDB | 1 | write | Deletes every key. |
| INFO [section ...] | -1 | readonly | Returns server, raft, clients, stats, store, transport, and memory sections. |
| COMMAND COUNT | 2 | readonly | Returns the number of commands. |
| COMMAND DOCS [name ...] | -2 | readonly | Returns command metadata. |
| COMMAND INFO [name ...] | -2 | readonly | Returns command arity and flags. |
| PING [message] | -1 | readonly | Returns PONG or the message. |
| ECHO message | 2 | readonly | Returns the message. |
| QUIT | 1 | readonly | Returns OK and closes the connection. |
| ASKING | 1 | readonly | Marks the next command as a retry after ASK. |

## Replies

- Simple strings: `+OK`, `+PONG`.
- Errors: `-ERR ...`, `-CLUSTERDOWN ...`, `-TRYAGAIN ...`, `-MOVED id addr`,
  `-ASK id addr`.
- Integers: `:42`.
- Bulk strings: `$5\r\nhello\r\n`, or `$-1\r\n` for nil.
- Arrays: `*2\r\n...`.

## SET options

- `EX seconds` or `PX milliseconds` sets an expiry.
- `NX` only sets when the key does not exist.
- `XX` only sets when the key exists.
- `KEEPTTL` keeps the existing expiry.
- Without `KEEPTTL`, SET clears the TTL.

## Cluster behavior

In forwarding mode, a follower relays a write or read to the leader and returns
the leader's reply. In redirect mode:

- `MOVED id addr` means the client should send the command to `addr` and
  update its slot map.
- `ASK id addr` means the leader is changing; send `ASKING` to `addr`, then the
  command, without updating the slot map.
- `TRYAGAIN` means the node is between leaders; retry after a short delay.
- `CLUSTERDOWN` means no leader is known; retry with backoff.

A client that follows MOVED should cache the address only until the next
redirect. A client that follows ASK must send ASKING first.

## INFO sections

`INFO` with no argument returns every section. Pass `server`, `raft`,
`clients`, `stats`, `store`, `transport`, or `memory` for one section.

```text
# Server
raftkv_version:1.0.0
node_id:1
role:leader
client_addr:127.0.0.1:6371
uptime_in_seconds:42
redirect_mode:false

# Raft
role:leader
term:3
leader_id:1
leader_addr:127.0.0.1:6371
is_leader:true
last_log_index:1204
commit_index:1204
applied_index:1204
election_timeout_ms:1000
peers:1=127.0.0.1:7001|127.0.0.1:6371,2=...,3=...
snapshot_index:1000
log_bytes:184320
fsync_policy:interval
```

## Exit codes

The server exits with 0 on a clean SIGTERM and 1 on a fatal startup error. The
chaos harness exits with 1 when a scenario fails or a history is not
linearizable. The benchmark exits with 1 when no operation succeeds.

## Errors

- `ERR wrong number of arguments for 'get' command`
- `ERR value is not an integer or out of range`
- `ERR Protocol error: ...`
- `ERR max number of clients reached`
- `CLUSTERDOWN no leader is known`
- `TRYAGAIN leadership is changing`
- `MOVED 2 127.0.0.1:6372`
- `ASK 2 127.0.0.1:6372`
