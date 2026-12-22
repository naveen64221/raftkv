# RaftKV

[![CI](https://github.com/naveen64221/raftkv/actions/workflows/ci.yml/badge.svg)](https://github.com/naveen64221/raftkv/actions/workflows/ci.yml)
![Go](https://img.shields.io/badge/Go-1.24-00ADD8)
![Dependencies](https://img.shields.io/badge/dependencies-0-brightgreen)

**A distributed key-value store built on the Raft consensus algorithm, written from scratch in Go
with only the standard library.**

Three or five servers keep identical copies of the data. One is elected leader; every write is
replicated to a majority and fsynced to disk before it is acknowledged. Kill the leader and the
others elect a new one in under a second, without losing an acknowledged write.

```
                      ┌──────────────── RaftKV cluster ────────────────┐
  client ──PUT /kv/x─▶│  n2 (follower) ──forward──▶ n1 (leader)         │
                      │                              │ AppendEntries     │
                      │              ┌───────────────┼───────────────┐   │
                      │              ▼               ▼               ▼   │
                      │         n1 log + WAL    n2 log + WAL    n3 log + WAL
                      │              └──── committed when a majority has it ──▶ apply to map
                      └─────────────────────────────────────────────────┘
```

## See it work

Every node serves a live dashboard (`http://localhost:8001`). Left: a healthy cluster with `n1` leading.
Right: `n1` was killed; `n2` won the election for term 2 within a second, and every key is still there.

| Healthy | Leader killed |
|---|---|
| ![Dashboard with n1 as leader](docs/images/dashboard.png) | ![n1 down, n2 elected leader](docs/images/dashboard-leader-killed.png) |

## Results

| Test | Result |
|------|--------|
| Kill the leader during 200 writes (3 real processes, HTTP, disk) | **200/200** acknowledged writes on all 3 nodes; new leader accepting writes after **~450 ms** |
| 4 clients writing and reading while 2 leaders are killed (5 nodes) | ~800 acknowledged writes per run, **0 lost, 0 stale reads**, 10/10 runs |
| Network partition: old leader stranded in a minority | its write is **never committed**; the majority elects a leader and keeps serving |
| Full cluster restart | all data recovered from the write-ahead log |
| 16 tests (fault injection, storage, HTTP cluster), race detector on | **all 16 run 10× in a row, 0 failures** |

### Throughput

| Setup | Writes/sec | Latency |
|-------|-----------|---------|
| 3 nodes, in-memory storage, 1 client | ~78,000 | 13 µs |
| 3 nodes, in-memory storage, 4 clients | ~105,000 | 9.5 µs |
| 3 nodes, **fsynced to disk**, 4 clients | **~7,000** | 144 µs |

<sub>Go benchmarks on a 2-core cloud dev VM (`-cpu 4`) with an in-process network (`go test ./kv -bench .`).
They measure the algorithm and storage, not network latency. Your numbers will differ.</sub>

## How it works

**Leader election.** Every node waits a random 300–600 ms for a heartbeat. If none arrives, it
becomes a candidate, increases the term, and asks for votes. A node votes once per term, and only
for a candidate whose log is at least as up to date as its own, so a new leader always has every
committed entry.

**Log replication.** The leader appends each command to its log and sends `AppendEntries` to the
followers. A follower accepts entries only if its log matches the leader's at the previous index;
otherwise it replies with a conflict hint (term and first index), so the leader can skip back a
whole term per round trip instead of one entry.

**Commit rule.** An entry is committed once a majority stores it, and only entries from the
leader's current term are counted directly (Raft §5.4.2). A new leader appends a no-op entry so
older entries get committed promptly.

**Linearizable reads.** Reads also go through the log, so a read can never return data older than
an acknowledged write, even right after a leader change.

**Durability.** Term and vote are written atomically (temp file, fsync, rename). Log entries go to
an append-only file that is fsynced before the node replies. A half-written last line from a crash
is detected and discarded on startup; that entry was never acknowledged, so this is safe.

**Any node serves clients.** Followers forward requests to the leader once; if an election is in
progress, they return `503` and the client retries.

## Run it

**Docker (3 nodes):**

```bash
docker compose up -d --build
curl -X PUT --data 'Dayton' localhost:8001/kv/city      # write through any node
curl localhost:8003/kv/city                             # read from another node
curl localhost:8002/status                              # role, term, leader, commit index
# open http://localhost:8001 for the live dashboard
./scripts/chaos.sh                                      # kill the leader during 200 writes
docker compose down -v
```

**Without Docker:** `./scripts/local-cluster.sh up`, then `MODE=local ./scripts/chaos.sh`,
then `./scripts/local-cluster.sh down`.

**Tests:** `go test ./... -race` (fault injection: partitions, crashes, restarts, 10% packet loss).

| API | |
|-----|---|
| `PUT /kv/{key}` (body = value) | `200 {"key","value"}` |
| `GET /kv/{key}` | `200 {"key","value"}` or `404` |
| `DELETE /kv/{key}` | `204` |
| `GET /status` | node role, term, leader, commit index, key count |
| `GET /cluster` | every node's status plus the data (used by the dashboard) |
| `GET /` | live dashboard |

## Lessons learned

- **The first version rewrote the whole log on every write.** Writes got slower as the log grew
  (328 µs each after 15,000 entries). Replacing it with an append-only write-ahead log made writes
  **25× faster** and constant-time.
- **A stopped node must never write to storage.** In tests, a crashed node's late RPC replies could
  persist old state after its replacement had started. Storage writes are now refused once a node
  stops.
- **Windows is not Linux.** The tests passed on Linux and failed on Windows: Windows will not
  rename over or delete a file that is still open. Storage now has an explicit `Close()`, and files
  are closed before they are replaced.
- **A test that passes is not always a test that tests.** The first crash test finished its writes
  before any leader was killed. It now keeps writing until two leaders have crashed, and fails if
  they have not.

## Limitations

These are deliberate scope cuts, listed so nobody mistakes this for production software:

- **No log compaction or snapshots.** The log grows forever and restart replays all of it.
- **Static membership.** Nodes are fixed at startup; there is no joint-consensus reconfiguration.
- **One fsync per proposal.** Batching (group commit) would raise disk throughput a lot.
- **Reads go through the log.** This is simple and correct; ReadIndex or leases would make reads cheaper.
- **No client request deduplication.** It is not needed today because puts and deletes are
  idempotent, but operations like increment would need it.

## Project layout

```
raft/        Raft: election, replication, commit, persistence (WAL), in-memory and HTTP transports
  cluster_test.go   fault-injection tests: partitions, crashes, restarts, packet loss
kv/          replicated key-value store, HTTP API with leader forwarding, benchmarks
cmd/raftkv/  the server binary
scripts/     chaos test, local cluster without Docker
```

Based on the Raft paper: Diego Ongaro and John Ousterhout, *In Search of an Understandable
Consensus Algorithm* (USENIX ATC 2014).
