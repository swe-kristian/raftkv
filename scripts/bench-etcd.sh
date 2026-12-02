#!/usr/bin/env bash
# Runs the etcd official benchmark tool against a three-node local etcd cluster
# with the same 1 KB value size and client count used for raftkv.
set -euo pipefail

ETCD="${ETCD:-/home/z/my-project/work/tools/etcd/etcd}"
ETCDCTL="${ETCDCTL:-/home/z/my-project/work/tools/etcd/etcdctl}"
BENCH="${BENCH:-/home/z/my-project/work/tools/etcd/bin/benchmark}"
WORK="${WORK:-/tmp/etcd-bench}"
CLIENTS="${CLIENTS:-64}"
TOTAL="${TOTAL:-50000}"

rm -rf "$WORK"
mkdir -p "$WORK"
trap 'kill $(jobs -p) 2>/dev/null || true' EXIT

cluster="infra1=http://127.0.0.1:12380,infra2=http://127.0.0.1:22380,infra3=http://127.0.0.1:32380"
for id in 1 2 3; do
  client_port=$((2378 + id))
  peer_port=$((12380 + (id - 1) * 10000))
  "$ETCD" --name "infra$id" --data-dir "$WORK/n$id" \
    --listen-peer-urls "http://127.0.0.1:$peer_port" \
    --initial-advertise-peer-urls "http://127.0.0.1:$peer_port" \
    --listen-client-urls "http://127.0.0.1:$client_port" \
    --advertise-client-urls "http://127.0.0.1:$client_port" \
    --initial-cluster-token "etcd-bench-$$" \
    --initial-cluster "$cluster" \
    --initial-cluster-state new \
    --log-level error >"$WORK/n$id.log" 2>&1 &
done

sleep 3
"$ETCDCTL" --endpoints=127.0.0.1:2379,127.0.0.1:2380,127.0.0.1:2381 endpoint health || true
"$BENCH" put \
  --endpoints 127.0.0.1:2379,127.0.0.1:2380,127.0.0.1:2381 \
  --target-leader --conns "$CLIENTS" --clients "$CLIENTS" \
  --val-size 1024 --total "$TOTAL"
