package transport

import (
  "context"
  "time"

  kvpb "raftkv/gen/kvpb"
  "raftkv/internal/kv"
  "raftkv/internal/raft"
)

type KVService struct {
  kvpb.UnimplementedKVServer

  nodeID string
  raft   *raft.Raft
  sm     *kv.StateMachine
}

func NewKVService(nodeID string, r *raft.Raft, sm *kv.StateMachine) *KVService {
  return &KVService{nodeID: nodeID, raft: r, sm: sm}
}

func (s *KVService) Close() {}

func (s *KVService) Health(ctx context.Context, _ *kvpb.HealthRequest) (*kvpb.HealthResponse, error) {
  st := s.raft.Status()
  return &kvpb.HealthResponse{
    NodeId: s.nodeID,
    Role: string(st.Role),
    Term: st.Term,
    LeaderId: st.LeaderID,
  }, nil
}

func (s *KVService) Get(ctx context.Context, req *kvpb.GetRequest) (*kvpb.GetResponse, error) {
  st := s.raft.Status()
  // Simplest linearizable read: leader-only.
  if st.Role != raft.Leader {
    return &kvpb.GetResponse{Found: false, LeaderHint: st.LeaderID}, nil
  }
  v, ok := s.sm.Get(req.Key)
  return &kvpb.GetResponse{Found: ok, Value: v}, nil
}

func (s *KVService) Put(ctx context.Context, req *kvpb.PutRequest) (*kvpb.PutResponse, error) {
  st := s.raft.Status()
  if st.Role != raft.Leader {
    return &kvpb.PutResponse{Ok: false, LeaderHint: st.LeaderID}, nil
  }

  cmdBytes, err := kv.Encode(kv.Command{Op: kv.OpPut, Key: req.Key, Value: req.Value})
  if err != nil { return nil, err }

  // Ensure propose has a bounded wait.
  cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
  defer cancel()

  if err := s.raft.Propose(cctx, cmdBytes); err != nil {
    if err == raft.ErrNotLeader {
      st2 := s.raft.Status()
      return &kvpb.PutResponse{Ok: false, LeaderHint: st2.LeaderID}, nil
    }
    return nil, err
  }
  return &kvpb.PutResponse{Ok: true}, nil
}
