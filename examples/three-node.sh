#!/usr/bin/env bash
# Starts a three-node cluster on loopback with stable ports.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
WORK="${WORK:-/tmp/raftkv-example}"
mkdir -p "$WORK"

export PATH="/home/z/my-project/toolchains/go/bin:$PATH"
export GOPATH="${GOPATH:-/home/z/my-project/work/gopath}"
export GOCACHE="${GOCACHE:-/home/z/my-project/work/gocache}"

cd "$ROOT"
go build -o "$WORK/raftkv" ./cmd/raftkv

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
    --fsync interval --log-level info "${peers[@]}" &
done

wait
