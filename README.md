# RaftKV

A distributed key-value store built from scratch on top of the [Raft consensus algorithm](https://raft.github.io/raft.pdf). Nodes communicate over gRPC. Writes are replicated to a majority before returning to the client, and committed state survives leader failures and node restarts.

```
PUT hello world  →  node1 (leader)  →  replicate to node2 + node3  →  ok
kill node1       →  node2 wins election  →  GET hello  →  world  ✓
restart node1    →  replays WAL  →  catches up  →  GET hello  →  world  ✓
```

---

## Architecture

```
Client (gRPC)
     │
     ▼
┌────────────┐     AppendEntries / RequestVote / InstallSnapshot
│  KV Node   │◄──────────────────────────────────────────────────►  Peers
│            │
│ ┌────────┐ │
│ │  Raft  │ │   • runs election timer
│ │ Engine │ │   • replicates log entries
│ └───┬────┘ │
│     │ Apply│
│ ┌───▼────┐ │
│ │  KV SM │ │   • in-memory map[string]string
│ └────────┘ │
│            │
│ ┌────────┐ │
│ │  WAL   │ │   • state.json  (term + votedFor)
│ └────────┘ │   • raft.log    (log entries)
└────────────┘   • snapshot.bin (KV state snapshot)
```

### Packages

| Package | Role |
|---|---|
| `internal/raft` | Raft engine: election, log replication, commit, apply |
| `internal/wal` | Write-ahead log: atomic state, binary log, snapshots |
| `internal/kv` | State machine: `Apply`, `Get`, `Snapshot`, `Restore` |
| `internal/transport` | gRPC service handlers for KV and Raft RPCs |
| `internal/peers` | Lazy gRPC client pool to peer nodes |
| `internal/node` | Wires all components together |
| `gen/kvpb`, `gen/raftpb` | Protobuf-generated types and service stubs |

---

## Quickstart

**Local (3 nodes, no Docker)**
```bash
# Terminal 1 — start the cluster
./scripts/run_local.sh

# Terminal 2 — use the client
go run ./cmd/client --target localhost:9001 put hello world
go run ./cmd/client --target localhost:9001 get hello
# → NOT_LEADER leader_hint=2   (redirect to the actual leader)
go run ./cmd/client --target localhost:9002 get hello
# → world
```

**Docker**
```bash
make up          # docker compose up --build (3 nodes)
make down        # tear down + wipe volumes
```

**Tests**
```bash
go test ./... -race -v -timeout 90s
```

---

## How Raft Works (What This Project Taught Me)

### 1. Leader election is harder than it looks

The paper makes elections sound simple: nodes time out, become candidates, ask for votes, first to majority wins. In practice:

- **Split votes are a real trap.** If two nodes become candidates simultaneously and each votes for itself, neither gets a majority and the cluster is stuck. The fix: when an election times out without a winner, revert to Follower (clearing `votedFor`) rather than staying Candidate. This lets both nodes draw independent random timers next round, so one fires first and wins uncontested.
- **Blocking network calls kill you.** The original peer client used `grpc.WithBlock` — it waited up to 2 seconds for a TCP connection before sending the `RequestVote`. By the time the RPC arrived, the peer had already voted for itself. Switching to a lazy/async dial (`grpc.NewClient`) meant votes flew immediately and elections converged in under 400ms.

### 2. "Committed" and "applied" are not the same thing

A write is *committed* once a majority of nodes have it in their logs. But the state machine (`map[string]string`) doesn't see it until it's *applied* — a separate asynchronous step. Returning `ok` to the client after commit but before apply means a GET immediately after a PUT can miss the value. The fix: `Propose()` blocks until `cfg.Apply()` has been called, not just until quorum is reached.

### 3. The commit notification window is tiny

After reaching commit quorum, the leader updates its own `commitIndex`. Followers only learn the new `commitIndex` on the *next* `AppendEntries` message — which arrives on the next heartbeat tick (every 75ms). If the leader dies in that 75ms window, followers never learn the entry is committed and the new leader has to re-derive it. The fix: immediately broadcast `AppendEntries` with the new `leaderCommit` after every `commitIndex` advance, without waiting for the tick.

### 4. Shared channels cause subtle bugs

The apply loop and the election timer both needed to be woken up on events. Reusing the same channel (`heartbeatReset`) for both seemed fine — until the apply loop started draining the channel and stealing the election reset signals that were meant to prevent spurious re-elections. Separate channels (`heartbeatReset` for elections, `applyCh` for the apply loop) eliminated the interference.

### 5. The WAL shapes your whole restart story

An atomic State file (write to `.tmp`, rename) is necessary because a partial write during a crash would leave a corrupt `currentTerm`/`votedFor` — and a node that forgets who it voted for can grant two votes in the same term, breaking the safety guarantee. The binary log append-only format means log entries are never in a partially-written state; `TruncateSuffix` lets the leader overwrite a follower's conflicting suffix cleanly.

### 6. Raft safety is about term numbers, not clocks

There are no wall clocks in the safety arguments. A node with a stale term can't get votes (candidates reject lower-term requests), can't commit entries (the new leader won't replicate them), and will be converted to a follower the moment it receives any message from a higher-term node. All of this is enforced locally by comparing `currentTerm` — no distributed time sync required.

---

## What's Left

- **Log compaction** — the log grows forever until a snapshot is triggered and the prefix is discarded. The WAL and snapshot RPC are implemented; the missing piece is a threshold check that fires `TakeSnapshot` when `len(log) > N`.
- **Pre-Vote** — an isolated node keeps bumping its term. When it reconnects it forces a re-election unnecessarily. Pre-Vote asks "would you vote for me?" without actually incrementing term first.
- **Benchmarks** — no throughput/latency numbers yet. A `go test -bench` harness with a load generator is the next step.

---