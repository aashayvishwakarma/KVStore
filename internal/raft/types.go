package raft

import (
	"time"

	"raftkv/internal/peers"
)

type Role string

const (
	Follower  Role = "follower"
	Candidate Role = "candidate"
	Leader    Role = "leader"
)

type Config struct {
	ID      string
	Peers   *peers.PeerClients
	DataDir string

	// Apply is invoked (in order) when a log entry is committed.
	Apply func(commandBytes []byte) error

	// Restore is called during InstallSnapshot / startup to replace the
	// state machine with snapshot data.
	Restore func(snapshotData []byte) error

	// Timing knobs (optional — sensible defaults are used if zero)
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	HeartbeatInterval  time.Duration
}

type Status struct {
	Role        Role
	Term        int64
	LeaderID    string
	CommitIndex int64
	LastApplied int64
}
