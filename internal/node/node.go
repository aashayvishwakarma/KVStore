package node

import (
	"errors"
	"sync"

	"google.golang.org/grpc"

	kvpb "raftkv/gen/kvpb"
	raftpb "raftkv/gen/raftpb"
	"raftkv/internal/kv"
	"raftkv/internal/peers"
	"raftkv/internal/raft"
	"raftkv/internal/transport"
)

type Config struct {
	ID      string
	Addr    string
	Peers   map[string]string // id -> addr
	DataDir string
}

type Node struct {
	cfg Config

	raft *raft.Raft
	sm   *kv.StateMachine

	kvSvc   *transport.KVService
	raftSvc *transport.RaftService

	closeOnce sync.Once
	stopCh    chan struct{}
}

func New(cfg Config) (*Node, error) {
	if cfg.ID == "" || cfg.Addr == "" {
		return nil, errors.New("missing id/addr")
	}
	stopCh := make(chan struct{})

	sm := kv.NewStateMachine()

	// Raft transport clients to peers (gRPC)
	pc := peers.NewPeerClients(cfg.ID, cfg.Peers)

	r := raft.New(raft.Config{
		ID:      cfg.ID,
		Peers:   pc,
		DataDir: cfg.DataDir,
		Apply:   sm.Apply,
		Restore: sm.Restore,
	})

	kvSvc := transport.NewKVService(cfg.ID, r, sm)
	raftSvc := transport.NewRaftService(r)

	return &Node{
		cfg:     cfg,
		raft:    r,
		sm:      sm,
		kvSvc:   kvSvc,
		raftSvc: raftSvc,
		stopCh:  stopCh,
	}, nil
}

func (n *Node) ID() string { return n.cfg.ID }

func (n *Node) Register(s *grpc.Server) {
	kvpb.RegisterKVServer(s, n.kvSvc)
	raftpb.RegisterRaftServer(s, n.raftSvc)
}

func (n *Node) Close() {
	n.closeOnce.Do(func() {
		close(n.stopCh)
		n.raft.Stop()
		n.kvSvc.Close()
		n.sm.Close()
	})
}
