# RaftKV (Go) — Mini Distributed Key-Value Store w/ Full Raft

This is a repo skeleton to build a Raft-backed KV store in ~1 week.

## Quick start (local)
1) Install protoc + Go plugins:
   - protoc (via brew/apt)
   - `go install google.golang.org/protobuf/cmd/protoc-gen-go@latest`
   - `go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest`
2) Generate protobufs:
   - `make proto`
3) Run a 3-node cluster:
   - `make up`
4) Use the client:
   - `go run ./cmd/client --target localhost:9001 put foo bar`
   - `go run ./cmd/client --target localhost:9001 get foo`

## What’s included
- gRPC APIs: client KV service + internal Raft RPCs (RequestVote / AppendEntries / InstallSnapshot)
- Node wiring: starts gRPC server, Raft instance, apply loop, in-memory state machine
- Docker-compose: boot 3 nodes locally
- A 5-day build plan (below)

## 5-day build checklist
### Day 1 — Skeleton + proto + cluster boot
- [ ] `make proto` works (generates pb.go)
- [ ] `make up` brings up 3 nodes, health checks pass
- [ ] KV gRPC endpoints respond (even if unimplemented)

### Day 2 — Raft elections (no log replication yet)
- [ ] Roles + timers: follower/candidate/leader
- [ ] RequestVote RPC implemented
- [ ] Leader heartbeats (AppendEntries with empty entries)
- [ ] Demo: kill leader, new leader elected within election timeout

### Day 3 — Log replication + commit + apply
- [ ] AppendEntries with entries + consistency check
- [ ] Leader nextIndex/matchIndex, retry on failures
- [ ] Commit index advancement + apply channel
- [ ] Wire Put -> propose -> commit -> apply -> state machine
- [ ] Demo: Put on leader, Get returns committed value after failover

### Day 4 — Persistence (WAL) + snapshots
- [ ] Persist currentTerm/votedFor/log (WAL)
- [ ] Snapshot state machine + InstallSnapshot RPC
- [ ] Log compaction (truncate up to lastIncludedIndex)
- [ ] Demo: restart nodes; state recovers, disk doesn’t grow unbounded

### Day 5 — Correctness tests + chaos + metrics
- [ ] Integration tests for:
- [ ] - leader redirect, linearizability (leader-only reads)
- [ ] - crash/restart, partitions, delayed messages
- [ ] Add small load generator + measure ops/sec + p95 latency
- [ ] Write README demo steps + charts/screenshots

## Design notes (opinionated defaults)
- To keep linearizability simple, start with **leader-only GET**.
- Commands are encoded as JSON bytes in log entries (`internal/kv/command.go`).
- Snapshotting is optional until Day 4.

---
If you want, I can also add a `docs/` section with diagrams (state machine + RPC flows).
