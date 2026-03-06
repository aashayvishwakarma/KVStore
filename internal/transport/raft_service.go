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
	return s.r.HandleRequestVote(ctx, req)
}

func (s *RaftService) AppendEntries(ctx context.Context, req *raftpb.AppendEntriesRequest) (*raftpb.AppendEntriesResponse, error) {
	return s.r.HandleAppendEntries(ctx, req)
}

func (s *RaftService) InstallSnapshot(ctx context.Context, req *raftpb.InstallSnapshotRequest) (*raftpb.InstallSnapshotResponse, error) {
	return s.r.HandleInstallSnapshot(ctx, req)
}
