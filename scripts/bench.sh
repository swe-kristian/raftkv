#!/usr/bin/env bash
# Starts a three-node raftkv cluster on loopback and runs a short benchmark.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
WORK="$(mktemp -d /tmp/raftkv-bench-XXXXXX)"
DURATION="${DURATION:-30s}"
CLIENTS="${CLIENTS:-16}"
trap 'kill $(jobs -p) 2>/dev/null || true; rm -rf "$WORK"' EXIT

export PATH="/home/z/my-project/toolchains/go/bin:$PATH"
export GOPATH="${GOPATH:-/home/z/my-project/work/gopath}"
export GOCACHE="${GOCACHE:-/home/z/my-project/work/gocache}"

cd "$ROOT"
go build -o "$WORK/raftkv" ./cmd/raftkv
go build -o "$WORK/raftkv-bench" ./cmd/raftkv-bench

for id in 1 2 3; do
  port=$((6370 + id))
  raft=$((7000 + id))
  peers=()
  for other in 1 2 3; do
    if [ "$other" != "$id" ]; then
      peers+=("--peer" "$other=127.0.0.1:$((7000 + other))|127.0.0.1:$((6370 + other))")
    fi
  done
  "$WORK/raftkv" --id "$id" --data-dir "$WORK/n$id" \
    --listen "127.0.0.1:$port" --raft-listen "127.0.0.1:$raft" \
    --fsync interval --fsync-interval 1ms --snapshot-after 1000000 --election-ticks 30 \
    --log-level warn "${peers[@]}" &
done

sleep 6
"$WORK/raftkv-bench" \
  --addr 127.0.0.1:6371 --addr 127.0.0.1:6372 --addr 127.0.0.1:6373 --leader-only \
  --clients "$CLIENTS" --duration "$DURATION" --value-size 1024 --warmup 5s --reads 0
