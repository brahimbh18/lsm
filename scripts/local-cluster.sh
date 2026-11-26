#!/usr/bin/env bash
# Run an N-node cluster on this machine.
#
#   scripts/local-cluster.sh start [N]   build lsm-node and start N nodes (default 3)
#   scripts/local-cluster.sh status      show each node's STATUS
#   scripts/local-cluster.sh stop        stop every node (SIGTERM, graceful)
#
# Node i serves clients on 127.0.0.1:(6380+i) and Raft on 127.0.0.1:(7000+i).
# Data and logs go to ./local-cluster/ (ignored by git).
#   redis-cli -c -p 6381 SET a 1
set -euo pipefail
cd "$(dirname "$0")/.."
DIR=./local-cluster
BIN=$DIR/lsm-node

addresses() {
  local n=$1 raft="" clients=""
  for i in $(seq 1 "$n"); do
    raft+="${raft:+,}$i=127.0.0.1:$((7000 + i))"
    clients+="${clients:+,}$i=127.0.0.1:$((6380 + i))"
  done
  echo "$raft $clients"
}

case "${1:-}" in
start)
  n=${2:-3}
  mkdir -p "$DIR"
  go build -o "$BIN" ./cmd/lsm-node
  read -r raft clients < <(addresses "$n")
  echo "$n" > "$DIR/size"
  for i in $(seq 1 "$n"); do
    "$BIN" --id "$i" --raft "$raft" --clients "$clients" --data-dir "$DIR/node$i" \
      >> "$DIR/node$i.log" 2>&1 &
    echo $! > "$DIR/node$i.pid"
    echo "node $i: clients 127.0.0.1:$((6380 + i)), log $DIR/node$i.log"
  done
  ;;
status)
  n=$(cat "$DIR/size")
  for i in $(seq 1 "$n"); do
    echo "--- node $i"
    redis-cli -p $((6380 + i)) STATUS 2>/dev/null | tr -d '\r' || echo "(down)"
  done
  ;;
stop)
  for pidfile in "$DIR"/node*.pid; do
    [ -e "$pidfile" ] || continue
    kill "$(cat "$pidfile")" 2>/dev/null || true
    rm -f "$pidfile"
  done
  ;;
*)
  echo "usage: $0 start [N] | status | stop" >&2
  exit 2
  ;;
esac
