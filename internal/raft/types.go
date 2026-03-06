package raft

import (
  "time"
  "raftkv/internal/transport"
)

type Role string

const (
  Follower  Role = "follower"
  Candidate Role = "candidate"
  Leader    Role = "leader"
)

type Config struct {
  ID      string
  Peers   *transport.PeerClients
  DataDir string

  // Apply is invoked when a log entry is committed.
  Apply func(commandBytes []byte) error

  // Timing knobs (optional)
  ElectionTimeoutMin time.Duration
  ElectionTimeoutMax time.Duration
  HeartbeatInterval  time.Duration
}

type Status struct {
  Role     Role
  Term     int64
  LeaderID string
  CommitIndex int64
  LastApplied int64
}
