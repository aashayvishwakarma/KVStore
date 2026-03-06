package transport

import (
  "context"

  raftpb "raftkv/gen/raftpb"
  "raftkv/internal/raft"
)

type RaftService struct {
  raftpb.UnimplementedRaftServer
  r *raft.Raft
}

func NewRaftService(r *raft.Raft) *RaftService {
  return &RaftService{r: r}
}

func (s *RaftService) RequestVote(ctx context.Context, req *raftpb.RequestVoteRequest) (*raftpb.RequestVoteResponse, error) {
  // TODO: replace with typed handler (Day 2)
  // Placeholder: deny votes
  st := s.r.Status()
  return &raftpb.RequestVoteResponse{Term: st.Term, VoteGranted: false}, nil
}

func (s *RaftService) AppendEntries(ctx context.Context, req *raftpb.AppendEntriesRequest) (*raftpb.AppendEntriesResponse, error) {
  // TODO: replace with typed handler (Day 2/3)
  st := s.r.Status()
  return &raftpb.AppendEntriesResponse{Term: st.Term, Success: false}, nil
}

func (s *RaftService) InstallSnapshot(ctx context.Context, req *raftpb.InstallSnapshotRequest) (*raftpb.InstallSnapshotResponse, error) {
  // TODO: Day 4
  st := s.r.Status()
  return &raftpb.InstallSnapshotResponse{Term: st.Term, Success: false}, nil
}
