package transport

import (
  "context"
  "sync"
  "time"

  "google.golang.org/grpc"
  "google.golang.org/grpc/credentials/insecure"

  raftpb "raftkv/gen/raftpb"
)

// PeerClients holds gRPC clients to talk to other nodes' Raft service.
type PeerClients struct {
  selfID string
  peers  map[string]string

  mu sync.RWMutex
  conns map[string]*grpc.ClientConn
  raft  map[string]raftpb.RaftClient
}

func NewPeerClients(selfID string, peers map[string]string) *PeerClients {
  return &PeerClients{
    selfID: selfID,
    peers: peers,
    conns: map[string]*grpc.ClientConn{},
    raft:  map[string]raftpb.RaftClient{},
  }
}

func (p *PeerClients) IDs() []string {
  ids := make([]string, 0, len(p.peers))
  for id := range p.peers {
    if id == p.selfID { continue }
    ids = append(ids, id)
  }
  return ids
}

func (p *PeerClients) RaftClient(id string) (raftpb.RaftClient, error) {
  p.mu.Lock()
  defer p.mu.Unlock()

  if c, ok := p.raft[id]; ok {
    return c, nil
  }

  addr, ok := p.peers[id]
  if !ok { return nil, context.Canceled }

  ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
  defer cancel()

  conn, err := grpc.DialContext(ctx, addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock())
  if err != nil { return nil, err }

  p.conns[id] = conn
  p.raft[id] = raftpb.NewRaftClient(conn)
  return p.raft[id], nil
}

func (p *PeerClients) Close() {
  p.mu.Lock()
  defer p.mu.Unlock()
  for _, c := range p.conns {
    _ = c.Close()
  }
  p.conns = map[string]*grpc.ClientConn{}
  p.raft = map[string]raftpb.RaftClient{}
}
