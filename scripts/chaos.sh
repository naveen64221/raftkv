#!/usr/bin/env bash
# Kills the leader in the middle of a stream of writes, restarts it, and checks
# that every acknowledged write is still readable from every node.
#
#   ./scripts/chaos.sh            # cluster in Docker (docker compose up -d first)
#   MODE=local ./scripts/chaos.sh # cluster started with ./scripts/local-cluster.sh
set -uo pipefail

MODE="${MODE:-docker}"
WRITES="${WRITES:-200}"
NODES=(n1 n2 n3)
declare -A URL=([n1]=http://localhost:8001 [n2]=http://localhost:8002 [n3]=http://localhost:8003)

kill_node() {
  if [ "$MODE" = docker ]; then docker compose kill "$1" >/dev/null; else kill "$(cat ".pids/$1")"; fi
}
start_node() {
  if [ "$MODE" = docker ]; then docker compose start "$1" >/dev/null; else bash scripts/local-cluster.sh start "$1"; fi
}

leader() {
  for n in "${NODES[@]}"; do
    s=$(curl -s --max-time 1 "${URL[$n]}/status") || continue
    if echo "$s" | grep -q '"state":"leader"'; then echo "$n"; return; fi
  done
}

# Retry a request across nodes until it succeeds (elections take ~0.5s).
request() { # method key [value]
  for attempt in $(seq 1 40); do
    n=${NODES[$((attempt % 3))]}
    code=$(curl -s -o /tmp/raftkv-body -w '%{http_code}' --max-time 2 -X "$1" \
      ${3:+--data "$3"} "${URL[$n]}/kv/$2") || code=000
    if [ "$code" = 200 ]; then cat /tmp/raftkv-body; return 0; fi
    sleep 0.1
  done
  return 1
}

for i in $(seq 1 50); do [ -n "$(leader)" ] && break; sleep 0.2; done
first=$(leader)
[ -n "$first" ] || { echo "No leader. Is the cluster running?"; exit 1; }
echo "==> Leader is $first. Writing $WRITES keys; the leader is killed halfway."

acked=0
killed=""
for i in $(seq 1 "$WRITES"); do
  if [ "$i" -eq $((WRITES / 2)) ]; then
    killed=$(leader)
    echo "==> Killing leader $killed after $acked acknowledged writes"
    kill_node "$killed"
    t0=$(date +%s%N)
  fi
  if request PUT "chaos-$i" "value-$i" >/dev/null; then
    acked=$i
    if [ -n "${t0:-}" ] && [ -z "${recovered:-}" ]; then
      recovered=$(( ($(date +%s%N) - t0) / 1000000 ))
      echo "==> New leader $(leader) accepted writes ${recovered} ms after the crash"
    fi
  else
    echo "write chaos-$i failed"; exit 1
  fi
done

echo "==> Restarting $killed; it rejoins as a follower and catches up"
start_node "$killed"
sleep 3

missing=0
for n in "${NODES[@]}"; do
  for i in $(seq 1 "$acked"); do
    body=$(curl -s --max-time 2 "${URL[$n]}/kv/chaos-$i")
    echo "$body" | grep -q "\"value-$i\"" || missing=$((missing + 1))
  done
done
if [ "$missing" -eq 0 ]; then
  echo "PASS: $acked/$WRITES acknowledged writes readable on all 3 nodes after killing the leader"
else
  echo "FAIL: $missing reads missing"; exit 1
fi
