# RaftKV — Documentation

| Document | Description |
|---|---|
| [raft-state-machine.md](raft-state-machine.md) | Raft role transitions, timing parameters, persistent state, and the KV apply loop |
| [rpc-flows.md](rpc-flows.md) | Sequence diagrams for every gRPC call: Put, Get, Health, RequestVote, AppendEntries, InstallSnapshot |

---

## Quick mental model

```
Client
  │
  │  KV.Put / KV.Get / KV.Health   (kv.proto)
  ▼
┌─────────────────────────────────────────────┐
│  Node (gRPC server)                         │
│  ┌──────────┐    Propose()    ┌──────────┐  │
│  │ KV layer │ ──────────────► │   Raft   │  │
│  │          │ ◄── Apply() ─── │  engine  │  │
│  └──────────┘                 └────┬─────┘  │
│                                    │        │
│                  Raft.AppendEntries│        │
│                  Raft.RequestVote  │        │
│                  Raft.InstallSnapshot        │
└────────────────────────────────────┼────────┘
                                     │ internal Raft RPCs (raft.proto)
                               ┌─────▼──────┐
                               │  Peers     │
                               │  Node B/C  │
                               └────────────┘
```

All diagrams use [Mermaid](https://mermaid.js.org/) and render natively in
GitHub, VS Code (with the Mermaid extension), and most modern wiki tools.
