# RPC Flows

This document shows the full message paths for every gRPC call in the system —
both the **client-facing KV service** and the **internal Raft RPCs**.

---

## 1. Client `Put` → Raft commit → State Machine Apply

```mermaid
sequenceDiagram
    autonumber
    actor Client
    participant NodeA as Node A (leader)
    participant NodeB as Node B (follower)
    participant NodeC as Node C (follower)
    participant SM as State Machine

    Client->>NodeA: KV.Put(key, value)
    NodeA->>NodeA: encode KVCommand{OpPut, key, value}
    NodeA->>NodeA: append entry to local log (term T, index i)

    par replicate to peers
        NodeA->>NodeB: Raft.AppendEntries(term, prevLog…, [entry_i], leaderCommit)
        NodeA->>NodeC: Raft.AppendEntries(term, prevLog…, [entry_i], leaderCommit)
    end

    NodeB-->>NodeA: AppendEntriesResponse{success: true}
    NodeC-->>NodeA: AppendEntriesResponse{success: true}

    Note over NodeA: quorum reached (2/3 nodes acked)\nadvance commitIndex to i

    NodeA->>SM: Apply(commandBytes)  [via apply channel]
    SM-->>NodeA: nil (ok)
    NodeA-->>Client: PutResponse{ok: true}
```

---

## 2. Client `Get` (leader-only linearisable read)

```mermaid
sequenceDiagram
    autonumber
    actor Client
    participant NodeA as Node A (leader)
    participant SM as State Machine

    Client->>NodeA: KV.Get(key)
    NodeA->>NodeA: verify still leader\n(role == Leader)
    NodeA->>SM: Get(key)
    SM-->>NodeA: (value, found)
    NodeA-->>Client: GetResponse{found, value}
```

> **Non-leader redirect:** if a follower receives `Get` or `Put`, it returns
> a non-empty `leader_hint` field and the client retries against that address.

---

## 3. Leader Election — `RequestVote`

```mermaid
sequenceDiagram
    autonumber
    participant F  as Node A (follower → candidate)
    participant B  as Node B (follower)
    participant C  as Node C (follower)

    Note over F: election timeout fires
    F->>F: increment currentTerm\nset role = Candidate\nvote for self

    par send RequestVote to all peers
        F->>B: Raft.RequestVote{term, candidateId, lastLogIndex, lastLogTerm}
        F->>C: Raft.RequestVote{term, candidateId, lastLogIndex, lastLogTerm}
    end

    B-->>F: RequestVoteResponse{term, voteGranted: true}
    C-->>F: RequestVoteResponse{term, voteGranted: true}

    Note over F: votes_granted = 3 (self + B + C) > N/2\nbecome Leader

    F->>F: set role = Leader\ninitialise nextIndex / matchIndex

    par send initial heartbeats
        F->>B: Raft.AppendEntries{term, entries: [], leaderCommit}
        F->>C: Raft.AppendEntries{term, entries: [], leaderCommit}
    end
```

### Vote grant conditions

A follower grants a vote **only if**:
1. `request.term >= currentTerm`
2. `votedFor` is null or equals `candidateId`
3. Candidate's log is **at least as up-to-date** as the voter's log
   (compare `lastLogTerm`, then `lastLogIndex`)

---

## 4. Log Replication — `AppendEntries` (normal + conflict fix-up)

```mermaid
sequenceDiagram
    autonumber
    participant L  as Leader
    participant F  as Follower

    L->>F: AppendEntries{prevLogIndex=i-1, prevLogTerm=t, entries=[e_i]}

    alt consistency check passes (prevLog matches)
        F-->>L: AppendEntriesResponse{success: true}
        Note over L: advance matchIndex[F] = i\nadvance nextIndex[F] = i+1\ncheck majority → advance commitIndex
    else log inconsistency
        F-->>L: AppendEntriesResponse{success: false,\nconflictIndex=j, conflictTerm=ct}
        Note over L: decrement nextIndex[F] to conflictIndex\nretry with earlier prevLog
        L->>F: AppendEntries{prevLogIndex=j-1, …, entries=[e_j…e_i]}
        F-->>L: AppendEntriesResponse{success: true}
    end
```

---

## 5. Snapshot Transfer — `InstallSnapshot`

Triggered when a follower's log is so far behind that the leader has already
compacted the entries it needs.

```mermaid
sequenceDiagram
    autonumber
    participant L  as Leader
    participant F  as Lagging Follower
    participant SM as Follower State Machine

    Note over L: nextIndex[F] <= snapshotLastIndex\ncannot send missing entries

    L->>F: Raft.InstallSnapshot{\n  term, leaderId,\n  lastIncludedIndex, lastIncludedTerm,\n  snapshot bytes\n}

    F->>SM: discard current state\nrestore from snapshot bytes
    F->>F: truncate log up to lastIncludedIndex\nupdate commitIndex & lastApplied

    F-->>L: InstallSnapshotResponse{success: true}

    Note over L: update nextIndex[F] = lastIncludedIndex + 1
```

---

## 6. Health Check

```mermaid
sequenceDiagram
    autonumber
    actor Monitor
    participant N as Any Node

    Monitor->>N: KV.Health({})
    N-->>Monitor: HealthResponse{\n  node_id, role, term, leader_id\n}
```

Used by Docker health checks and external monitoring to determine cluster
topology without any side effects.

---

## RPC Summary Table

| RPC | Service | Caller | Direction |
|---|---|---|---|
| `Get` | `KV` | External client | client → any node |
| `Put` | `KV` | External client | client → leader |
| `Health` | `KV` | Monitor / Docker | client → any node |
| `RequestVote` | `Raft` | Candidate | peer → peer |
| `AppendEntries` | `Raft` | Leader (replication + heartbeat) | leader → follower |
| `InstallSnapshot` | `Raft` | Leader (catch-up) | leader → follower |
