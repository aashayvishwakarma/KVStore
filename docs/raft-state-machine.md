# Raft State Machine

This document covers all role transitions and the internal timers that drive them.

---

## Role Transitions

```mermaid
stateDiagram-v2
    direction LR

    [*] --> Follower : boot / recover from disk

    Follower --> Candidate : election timeout fires\n(no heartbeat received)
    Candidate --> Candidate : election timeout fires\n(split vote — restart)
    Candidate --> Leader : receives quorum of votes\n(votes_granted > N/2)
    Candidate --> Follower : discovers higher term\n(term in any RPC > currentTerm)
    Leader --> Follower : discovers higher term\n(term in any RPC > currentTerm)

    state Follower {
        [*] --> idle
        idle --> idle : receives AppendEntries (heartbeat)\n→ reset election timer
        idle --> idle : receives AppendEntries (entries)\n→ append + reset timer
        idle --> idle : receives RequestVote\n→ grant if term ok + log ok
    }

    state Candidate {
        [*] --> voting
        voting --> voting : self-vote, send RequestVote to all peers
        voting --> voting : collect responses
    }

    state Leader {
        [*] --> leading
        leading --> leading : send periodic heartbeats\n(empty AppendEntries)
        leading --> leading : client Put → Propose → replicate → commit → apply
    }
```

---

## Timing Parameters

| Parameter | Default | Effect |
|---|---|---|
| `ElectionTimeoutMin` | 250 ms | Minimum wait before calling an election |
| `ElectionTimeoutMax` | 450 ms | Maximum wait (randomised) |
| `HeartbeatInterval` | 75 ms | Leader sends heartbeat every N ms |

> **Rule:** `HeartbeatInterval` must be **well below** `ElectionTimeoutMin` to
> prevent unnecessary elections. A 3× headroom is recommended (75 ms vs 250 ms).

---

## Persistent State Written to WAL

```
currentTerm  — last term server has seen
votedFor     — candidateId granted vote in currentTerm (or null)
log[]        — log entries: {index, term, command}
```

Volatile state (commitIndex, lastApplied, nextIndex[], matchIndex[]) is
**reconstructed** from the log on restart and is never written to disk.

---

## State Machine (KV Apply Loop)

```mermaid
flowchart TD
    C([committed log entry]) --> D{decode command}
    D -->|OpPut| P[StateMachine.Apply\nwrite key→value to map]
    D -->|unknown op| SK[skip / ignore]
    P --> N([notify waiting client\nPropose unblocks])
    SK --> N2([drop — no client to notify])
```

The `Apply` callback is called **in-order** for every committed index so the
state machine always reflects a linearisable view of the log.
