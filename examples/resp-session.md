# RESP2 session

This is a transcript of a three-node cluster started with
`examples/three-node.sh`. The client is `redis-cli`. The node that accepts the
write may forward it to the leader, so the reply comes from the leader's
executor.

```text
$ redis-cli -p 6371 SET user:1 '{"name":"Ada"}'
OK

$ redis-cli -p 6372 GET user:1
"{\"name\":\"Ada\"}"

$ redis-cli -p 6373 SET counter 10 EX 60
OK

$ redis-cli -p 6371 TTL counter
58

$ redis-cli -p 6371 INCR counter
(integer) 11

$ redis-cli -p 6372 MSET k1 a k2 b k3 c
OK

$ redis-cli -p 6373 MGET k1 k2 k3
1) "a"
2) "b"
3) "c"

$ redis-cli -p 6371 INFO raft
# Raft
role:leader
term:1
leader_id:1
leader_addr:127.0.0.1:6371
is_leader:true
last_log_index:12
commit_index:12
applied_index:12
election_timeout_ms:1000
peers:1=127.0.0.1:7001|127.0.0.1:6371,2=...,3=...
snapshot_index:0
log_bytes:2211
fsync_policy:interval
snapshot_threshold:10000
data_dir:/tmp/raftkv-example/n1
```

A follower answers `role:follower` and `leader_id` points at the leader. A
client that sends a write to a follower gets the leader's reply because
forwarding is the default. Run the node with `--redirect` to receive MOVED and
ASK instead.
