// Package peers provides gRPC client management for Raft peer-to-peer communication.
// It is a separate package to avoid import cycles between internal/raft and internal/transport.
package peers

import (
	"context"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	raftpb "raftkv/gen/raftpb"
)

// PeerClients holds gRPC clients to talk to other nodes' Raft service.
// Connections are established lazily and without blocking so that the first
// RPC does not stall the caller while the TCP handshake is in flight.
type PeerClients struct {
	selfID string
	peers  map[string]string

	mu    sync.RWMutex
	conns map[string]*grpc.ClientConn
	raft  map[string]raftpb.RaftClient
}

func NewPeerClients(selfID string, peers map[string]string) *PeerClients {
	return &PeerClients{
		selfID: selfID,
		peers:  peers,
		conns:  map[string]*grpc.ClientConn{},
		raft:   map[string]raftpb.RaftClient{},
	}
}

func (p *PeerClients) IDs() []string {
	ids := make([]string, 0, len(p.peers))
	for id := range p.peers {
		if id == p.selfID {
			continue
		}
		ids = append(ids, id)
	}
	return ids
}

// RaftClient returns (creating if needed) a non-blocking gRPC client for id.
// The underlying connection is established in the background; the first RPC
// will fail fast if the peer is unreachable instead of blocking the caller.
func (p *PeerClients) RaftClient(id string) (raftpb.RaftClient, error) {
	// Fast path: already connected.
	p.mu.RLock()
	if c, ok := p.raft[id]; ok {
		p.mu.RUnlock()
		return c, nil
	}
	p.mu.RUnlock()

	p.mu.Lock()
	defer p.mu.Unlock()

	// Double-check under write lock.
	if c, ok := p.raft[id]; ok {
		return c, nil
	}

	addr, ok := p.peers[id]
	if !ok {
		return nil, context.Canceled
	}

	// Dial without WithBlock so connection is established asynchronously.
	// RPCs will be queued and retried by gRPC's internal machinery once
	// the connection comes up, or fail immediately with a deadline if
	// the caller sets a context timeout.
	conn, err := grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}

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
