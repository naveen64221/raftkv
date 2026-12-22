#!/usr/bin/env bash
# Runs a 3-node cluster as local processes (no Docker).
#   ./scripts/local-cluster.sh up | down | start n1
set -euo pipefail
PEERS="n1=http://localhost:8001,n2=http://localhost:8002,n3=http://localhost:8003"
declare -A PORT=([n1]=8001 [n2]=8002 [n3]=8003)
mkdir -p .pids logs
BIN="bin/raftkv$(go env GOEXE)"   # .exe on Windows
go build -o "$BIN" ./cmd/raftkv

start() {
  "./$BIN" -id "$1" -listen ":${PORT[$1]}" -data "data/$1" -peers "$PEERS" >>"logs/$1.log" 2>&1 &
  echo $! > ".pids/$1"
}

case "${1:-up}" in
  up)    for n in n1 n2 n3; do start "$n"; done; echo "Cluster up on ports 8001-8003 (logs in ./logs)";;
  start) start "$2";;
  down)  for f in .pids/*; do kill "$(cat "$f")" 2>/dev/null || true; rm -f "$f"; done; echo "Cluster stopped";;
esac
