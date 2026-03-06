package raft

import (
  "context"
  "errors"
  "sync"
  "time"
)

var (
  ErrNotLeader = errors.New("not leader")
  ErrStopped   = errors.New("stopped")
)

type Raft struct {
  cfg Config

  mu sync.RWMutex
  status Status
  stopped bool

  // TODO: persistent state: currentTerm, votedFor, log[]
  // TODO: volatile state: commitIndex, lastApplied
  // TODO: leader state: nextIndex, matchIndex

  stopCh chan struct{}
  doneCh chan struct{}
}

func New(cfg Config) *Raft {
  if cfg.ElectionTimeoutMin == 0 { cfg.ElectionTimeoutMin = 250 * time.Millisecond }
  if cfg.ElectionTimeoutMax == 0 { cfg.ElectionTimeoutMax = 450 * time.Millisecond }
  if cfg.HeartbeatInterval == 0 { cfg.HeartbeatInterval = 75 * time.Millisecond }

  r := &Raft{
    cfg: cfg,
    status: Status{
      Role: Follower,
      Term: 0,
      LeaderID: "",
    },
    stopCh: make(chan struct{}),
    doneCh: make(chan struct{}),
  }

  // TODO: load persistent state (term/vote/log) from disk
  go r.run()
  return r
}

func (r *Raft) Stop() {
  r.mu.Lock()
  if r.stopped {
    r.mu.Unlock()
    return
  }
  r.stopped = true
  r.mu.Unlock()

  close(r.stopCh)
  <-r.doneCh
}

func (r *Raft) Status() Status {
  r.mu.RLock()
  defer r.mu.RUnlock()
  return r.status
}

// Propose appends a command to the log (leader-only), returns when committed (or context cancels).
func (r *Raft) Propose(ctx context.Context, command []byte) error {
  // TODO: leader check + append + replicate + wait for commit
  if r.Status().Role != Leader {
    return ErrNotLeader
  }
  // placeholder: pretend success (replace on Day 3)
  return nil
}

// --- RPC handlers called by transport layer ---

func (r *Raft) HandleRequestVote(ctx context.Context, req any) (any, error) {
  // TODO: implement Day 2
  return nil, nil
}

func (r *Raft) HandleAppendEntries(ctx context.Context, req any) (any, error) {
  // TODO: implement Day 2/3
  return nil, nil
}

func (r *Raft) HandleInstallSnapshot(ctx context.Context, req any) (any, error) {
  // TODO: implement Day 4
  return nil, nil
}

// --- main loop ---
func (r *Raft) run() {
  defer close(r.doneCh)
  // TODO: election timer, heartbeats, apply loop
  <-r.stopCh
}
