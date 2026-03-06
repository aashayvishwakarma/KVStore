package raft

import (
	"context"
	"errors"
	"log"
	"math/rand"
	"sync"
	"time"

	raftpb "raftkv/gen/raftpb"
	"raftkv/internal/wal"
)

var (
	ErrNotLeader = errors.New("not leader")
	ErrStopped   = errors.New("stopped")
)

// pendingProposal tracks an in-flight client proposal waiting for commit.
type pendingProposal struct {
	done chan error
}

// Raft is the consensus engine.
type Raft struct {
	cfg Config

	mu sync.Mutex // protects all state below

	// Role + visible status
	role     Role
	leaderID string

	// Persistent state (saved to WAL on every mutation)
	currentTerm int64
	votedFor    string
	log         []raftpb.LogEntry // log[0] is a sentinel (index=snapIndex,term=snapTerm)

	// Volatile
	commitIndex int64
	lastApplied int64

	// Leader-only (reset on each election win)
	nextIndex  map[string]int64
	matchIndex map[string]int64

	// Proposal tracking (leader-only)
	pending map[int64]*pendingProposal

	// WAL
	w *wal.WAL

	// Snapshot metadata
	snapIndex int64
	snapTerm  int64

	// heartbeatReset: signals follower/candidate that a valid message arrived
	//   → reset election timer
	// applyCh: signals applyLoop that commitIndex may have advanced
	heartbeatReset chan struct{}
	applyCh        chan struct{}
	stopCh         chan struct{}
	doneCh         chan struct{}
	stopped        bool
}

func New(cfg Config) *Raft {
	if cfg.ElectionTimeoutMin == 0 {
		cfg.ElectionTimeoutMin = 250 * time.Millisecond
	}
	if cfg.ElectionTimeoutMax == 0 {
		cfg.ElectionTimeoutMax = 450 * time.Millisecond
	}
	if cfg.HeartbeatInterval == 0 {
		cfg.HeartbeatInterval = 75 * time.Millisecond
	}

	r := &Raft{
		cfg:            cfg,
		role:           Follower,
		log:            []raftpb.LogEntry{{Index: 0, Term: 0}}, // sentinel
		pending:        make(map[int64]*pendingProposal),
		heartbeatReset: make(chan struct{}, 1),
		applyCh:        make(chan struct{}, 1),
		stopCh:         make(chan struct{}),
		doneCh:         make(chan struct{}),
	}

	if cfg.DataDir != "" {
		w, err := wal.Open(cfg.DataDir)
		if err != nil {
			log.Printf("[raft %s] WAL open error: %v", cfg.ID, err)
		} else {
			r.w = w
			r.loadPersisted()
		}
	}

	go r.run()
	return r
}

// loadPersisted restores term, votedFor, log, and snapshot from WAL.
func (r *Raft) loadPersisted() {
	term, votedFor, err := r.w.LoadState()
	if err == nil {
		r.currentTerm = term
		r.votedFor = votedFor
	}

	snapIdx, snapTerm, snapData, err := r.w.LoadSnapshot()
	if err == nil && snapData != nil {
		r.snapIndex = snapIdx
		r.snapTerm = snapTerm
		r.commitIndex = snapIdx
		r.lastApplied = snapIdx
		r.log = []raftpb.LogEntry{{Index: snapIdx, Term: snapTerm}}
		if r.cfg.Restore != nil {
			_ = r.cfg.Restore(snapData)
		}
	}

	entries, err := r.w.LoadEntries()
	if err != nil {
		return
	}
	for _, e := range entries {
		if e.Index > r.snapIndex {
			r.log = append(r.log, raftpb.LogEntry{
				Index:   e.Index,
				Term:    e.Term,
				Command: e.Command,
			})
		}
	}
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
	if r.w != nil {
		_ = r.w.Close()
	}
}

// Status returns a snapshot of the node's public state (safe to call concurrently).
func (r *Raft) Status() Status {
	r.mu.Lock()
	defer r.mu.Unlock()
	return Status{
		Role:        r.role,
		Term:        r.currentTerm,
		LeaderID:    r.leaderID,
		CommitIndex: r.commitIndex,
		LastApplied: r.lastApplied,
	}
}

// ---- Propose (leader-only) ----

func (r *Raft) Propose(ctx context.Context, command []byte) error {
	r.mu.Lock()
	if r.role != Leader {
		r.mu.Unlock()
		return ErrNotLeader
	}

	idx := r.lastLogIndex() + 1
	entry := raftpb.LogEntry{Index: idx, Term: r.currentTerm, Command: command}
	r.log = append(r.log, entry)
	r.persistEntries([]raftpb.LogEntry{entry})

	pp := &pendingProposal{done: make(chan error, 1)}
	r.pending[idx] = pp
	r.mu.Unlock()

	select {
	case err := <-pp.done:
		return err
	case <-ctx.Done():
		r.mu.Lock()
		delete(r.pending, idx)
		r.mu.Unlock()
		return ctx.Err()
	case <-r.stopCh:
		return ErrStopped
	}
}

// ---- RPC handlers ----

func (r *Raft) HandleRequestVote(ctx context.Context, req *raftpb.RequestVoteRequest) (*raftpb.RequestVoteResponse, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	resp := &raftpb.RequestVoteResponse{Term: r.currentTerm, VoteGranted: false}

	if req.Term < r.currentTerm {
		return resp, nil
	}
	if req.Term > r.currentTerm {
		r.becomeFollower(req.Term, "")
	}

	candUpToDate := req.LastLogTerm > r.lastLogTerm() ||
		(req.LastLogTerm == r.lastLogTerm() && req.LastLogIndex >= r.lastLogIndex())

	if (r.votedFor == "" || r.votedFor == req.CandidateId) && candUpToDate {
		r.votedFor = req.CandidateId
		r.currentTerm = req.Term
		r.persistState()
		r.signalHeartbeatReset()
		resp.Term = r.currentTerm
		resp.VoteGranted = true
	}
	return resp, nil
}

func (r *Raft) HandleAppendEntries(ctx context.Context, req *raftpb.AppendEntriesRequest) (*raftpb.AppendEntriesResponse, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	resp := &raftpb.AppendEntriesResponse{Term: r.currentTerm, Success: false}

	if req.Term < r.currentTerm {
		return resp, nil
	}
	if req.Term >= r.currentTerm {
		r.becomeFollower(req.Term, req.LeaderId)
	}
	r.signalHeartbeatReset()
	resp.Term = r.currentTerm

	// Verify prevLog consistency.
	if req.PrevLogIndex > 0 {
		if req.PrevLogIndex < r.snapIndex {
			// Already compacted — leader knows it.
			resp.Success = true
		} else if req.PrevLogIndex == r.snapIndex {
			if req.PrevLogTerm != r.snapTerm {
				resp.ConflictIndex = 1
				return resp, nil
			}
			resp.Success = true
		} else {
			si := r.logicalToSlice(req.PrevLogIndex)
			if si < 0 || si >= int64(len(r.log)) {
				resp.ConflictIndex = r.lastLogIndex() + 1
				return resp, nil
			}
			if r.log[si].Term != req.PrevLogTerm {
				conflictTerm := r.log[si].Term
				resp.ConflictTerm = conflictTerm
				ci := req.PrevLogIndex
				for ci > r.snapIndex {
					s2 := r.logicalToSlice(ci - 1)
					if s2 < 0 || s2 >= int64(len(r.log)) || r.log[s2].Term != conflictTerm {
						break
					}
					ci--
				}
				resp.ConflictIndex = ci
				return resp, nil
			}
			resp.Success = true
		}
	} else {
		// prevLogIndex == 0 means "start of log" — always consistent.
		resp.Success = true
	}

	if !resp.Success {
		return resp, nil
	}

	// Append new entries, overwriting conflicts.
	for _, ep := range req.Entries {
		e := *ep
		si := r.logicalToSlice(e.Index)
		if si < 0 {
			continue // already snapshotted
		}
		if si < int64(len(r.log)) {
			if r.log[si].Term != e.Term {
				// Conflict — truncate suffix starting here.
				r.log = r.log[:si]
				if r.w != nil {
					_ = r.w.TruncateSuffix(e.Index)
				}
			} else {
				continue // already stored
			}
		}
		r.log = append(r.log, e)
		r.persistEntries([]raftpb.LogEntry{e})
	}

	// Advance commit index.
	if req.LeaderCommit > r.commitIndex {
		newCommit := req.LeaderCommit
		if last := r.lastLogIndex(); last < newCommit {
			newCommit = last
		}
		if newCommit > r.commitIndex {
			r.commitIndex = newCommit
			r.signalApply()
		}
	}
	return resp, nil
}

func (r *Raft) HandleInstallSnapshot(ctx context.Context, req *raftpb.InstallSnapshotRequest) (*raftpb.InstallSnapshotResponse, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	resp := &raftpb.InstallSnapshotResponse{Term: r.currentTerm, Success: false}

	if req.Term < r.currentTerm {
		return resp, nil
	}
	r.becomeFollower(req.Term, req.LeaderId)
	r.signalHeartbeatReset()
	resp.Term = r.currentTerm

	if req.LastIncludedIndex <= r.snapIndex {
		resp.Success = true
		return resp, nil
	}

	keep := r.logicalToSlice(req.LastIncludedIndex + 1)
	if keep < 0 || keep >= int64(len(r.log)) {
		r.log = []raftpb.LogEntry{{Index: req.LastIncludedIndex, Term: req.LastIncludedTerm}}
	} else {
		r.log = append([]raftpb.LogEntry{}, r.log[keep:]...)
		r.log[0] = raftpb.LogEntry{Index: req.LastIncludedIndex, Term: req.LastIncludedTerm}
	}

	r.snapIndex = req.LastIncludedIndex
	r.snapTerm = req.LastIncludedTerm
	r.commitIndex = req.LastIncludedIndex
	r.lastApplied = req.LastIncludedIndex

	if r.w != nil {
		_ = r.w.SaveSnapshot(req.LastIncludedIndex, req.LastIncludedTerm, req.Snapshot)
	}
	if r.cfg.Restore != nil {
		_ = r.cfg.Restore(req.Snapshot)
	}

	resp.Success = true
	return resp, nil
}

// ---- Main run loop ----

func (r *Raft) run() {
	defer close(r.doneCh)
	go r.applyLoop()

	for {
		r.mu.Lock()
		role := r.role
		r.mu.Unlock()

		switch role {
		case Follower, Candidate:
			r.runFollowerOrCandidate()
		case Leader:
			r.runLeader()
		}

		select {
		case <-r.stopCh:
			return
		default:
		}
	}
}

func (r *Raft) runFollowerOrCandidate() {
	timer := time.NewTimer(r.electionTimeout())
	defer timer.Stop()

	for {
		select {
		case <-r.stopCh:
			return
		case <-r.heartbeatReset:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(r.electionTimeout())
		case <-timer.C:
			r.startElection()
			return
		}
	}
}

func (r *Raft) runLeader() {
	r.mu.Lock()
	r.nextIndex = make(map[string]int64)
	r.matchIndex = make(map[string]int64)
	for _, id := range r.cfg.Peers.IDs() {
		r.nextIndex[id] = r.lastLogIndex() + 1
		r.matchIndex[id] = 0
	}
	r.mu.Unlock()

	// Immediate heartbeat so followers learn the new leader right away.
	r.broadcastAppendEntries()

	ticker := time.NewTicker(r.cfg.HeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-r.stopCh:
			return
		case <-ticker.C:
			r.mu.Lock()
			role := r.role
			r.mu.Unlock()
			if role != Leader {
				return
			}
			r.broadcastAppendEntries()
		}
	}
}

// startElection transitions to Candidate and solicits votes from peers.
func (r *Raft) startElection() {
	r.mu.Lock()
	r.currentTerm++
	r.role = Candidate
	r.votedFor = r.cfg.ID
	r.leaderID = ""
	term := r.currentTerm
	lastIdx := r.lastLogIndex()
	lastTerm := r.lastLogTerm()
	r.persistState()
	peers := r.cfg.Peers.IDs()
	r.mu.Unlock()

	log.Printf("[raft %s] starting election for term %d", r.cfg.ID, term)

	votes := 1 // self-vote
	total := 1 + len(peers)
	majority := total/2 + 1

	var voteMu sync.Mutex
	var wg sync.WaitGroup
	wonElection := make(chan struct{}, 1)
	higherTerm := make(chan int64, 1)

	for _, peerID := range peers {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			client, err := r.cfg.Peers.RaftClient(id)
			if err != nil {
				return
			}
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			defer cancel()

			resp, err := client.RequestVote(ctx, &raftpb.RequestVoteRequest{
				Term:         term,
				CandidateId:  r.cfg.ID,
				LastLogIndex: lastIdx,
				LastLogTerm:  lastTerm,
			})
			if err != nil {
				return
			}
			if resp.Term > term {
				select {
				case higherTerm <- resp.Term:
				default:
				}
				return
			}
			if resp.VoteGranted {
				voteMu.Lock()
				votes++
				v := votes
				voteMu.Unlock()
				if v >= majority {
					select {
					case wonElection <- struct{}{}:
					default:
					}
				}
			}
		}(peerID)
	}

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()

	timeout := r.electionTimeout()
	select {
	case <-r.stopCh:
		return
	case t := <-higherTerm:
		r.mu.Lock()
		r.becomeFollower(t, "")
		r.mu.Unlock()
		return
	case <-wonElection:
		r.mu.Lock()
		if r.role == Candidate && r.currentTerm == term {
			r.role = Leader
			r.leaderID = r.cfg.ID
			log.Printf("[raft %s] became leader for term %d", r.cfg.ID, term)
		}
		r.mu.Unlock()
		return
	case <-time.After(timeout):
		// Split vote — revert to Follower so timers re-randomise independently.
		r.mu.Lock()
		if r.role == Candidate {
			r.role = Follower
			r.votedFor = ""
			r.persistState()
		}
		r.mu.Unlock()
		return
	case <-done:
		return
	}
}

// broadcastAppendEntries sends AppendEntries RPCs to all peers.
func (r *Raft) broadcastAppendEntries() {
	r.mu.Lock()
	if r.role != Leader {
		r.mu.Unlock()
		return
	}
	term := r.currentTerm
	commitIndex := r.commitIndex
	peers := r.cfg.Peers.IDs()
	r.mu.Unlock()

	for _, peerID := range peers {
		go r.sendAppendEntries(peerID, term, commitIndex)
	}
}

func (r *Raft) sendAppendEntries(id string, term, leaderCommit int64) {
	r.mu.Lock()
	if r.role != Leader || r.currentTerm != term {
		r.mu.Unlock()
		return
	}
	ni := r.nextIndex[id]
	if ni <= r.snapIndex {
		r.mu.Unlock()
		r.sendInstallSnapshot(id, term)
		return
	}

	prevIdx := ni - 1
	var prevTerm int64
	si := r.logicalToSlice(prevIdx)
	if si >= 0 && si < int64(len(r.log)) {
		prevTerm = r.log[si].Term
	}

	var entries []raftpb.LogEntry
	startSlice := r.logicalToSlice(ni)
	if startSlice >= 0 && startSlice < int64(len(r.log)) {
		entries = append(entries, r.log[startSlice:]...)
	}
	r.mu.Unlock()

	client, err := r.cfg.Peers.RaftClient(id)
	if err != nil {
		return
	}

	pbEntries := make([]*raftpb.LogEntry, len(entries))
	for i := range entries {
		e := entries[i]
		pbEntries[i] = &e
	}

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	resp, err := client.AppendEntries(ctx, &raftpb.AppendEntriesRequest{
		Term:         term,
		LeaderId:     r.cfg.ID,
		PrevLogIndex: prevIdx,
		PrevLogTerm:  prevTerm,
		Entries:      pbEntries,
		LeaderCommit: leaderCommit,
	})
	if err != nil {
		return
	}

	r.mu.Lock()

	if resp.Term > r.currentTerm {
		r.becomeFollower(resp.Term, "")
		r.mu.Unlock()
		return
	}
	if r.role != Leader || r.currentTerm != term {
		r.mu.Unlock()
		return
	}

	if resp.Success {
		matched := prevIdx + int64(len(entries))
		if matched > r.matchIndex[id] {
			r.matchIndex[id] = matched
		}
		r.nextIndex[id] = r.matchIndex[id] + 1
		prevCommit := r.commitIndex
		r.maybeAdvanceCommit(term)
		newCommit := r.commitIndex
		r.mu.Unlock()
		// If commitIndex advanced, immediately push the new leaderCommit to
		// all followers without waiting for the next 75 ms heartbeat tick.
		// This is critical for durability: if the leader dies before the next
		// tick, followers will never learn the entry is committed.
		if newCommit > prevCommit {
			go r.broadcastAppendEntries()
		}
	} else {
		if resp.ConflictIndex > 0 {
			r.nextIndex[id] = resp.ConflictIndex
		} else if r.nextIndex[id] > r.snapIndex+1 {
			r.nextIndex[id]--
		}
		r.mu.Unlock()
	}
}

func (r *Raft) sendInstallSnapshot(id string, term int64) {
	r.mu.Lock()
	if r.role != Leader || r.w == nil {
		r.mu.Unlock()
		return
	}
	snapIdx := r.snapIndex
	snapTerm := r.snapTerm
	r.mu.Unlock()

	_, _, snapData, err := r.w.LoadSnapshot()
	if err != nil || snapData == nil {
		return
	}

	client, err := r.cfg.Peers.RaftClient(id)
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	resp, err := client.InstallSnapshot(ctx, &raftpb.InstallSnapshotRequest{
		Term:              term,
		LeaderId:          r.cfg.ID,
		LastIncludedIndex: snapIdx,
		LastIncludedTerm:  snapTerm,
		Snapshot:          snapData,
	})
	if err != nil {
		return
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if resp.Term > r.currentTerm {
		r.becomeFollower(resp.Term, "")
		return
	}
	if r.role == Leader && r.currentTerm == term {
		r.nextIndex[id] = snapIdx + 1
		r.matchIndex[id] = snapIdx
	}
}

// maybeAdvanceCommit checks if a new commitIndex can be established.
// Must be called with r.mu held.
func (r *Raft) maybeAdvanceCommit(term int64) {
	peers := r.cfg.Peers.IDs()
	total := 1 + len(peers)
	majority := total/2 + 1

	for idx := r.lastLogIndex(); idx > r.commitIndex; idx-- {
		si := r.logicalToSlice(idx)
		if si < 0 || si >= int64(len(r.log)) {
			continue
		}
		if r.log[si].Term != term {
			continue // Raft §5.4.2: only commit entries from current term
		}
		count := 1
		for _, id := range peers {
			if r.matchIndex[id] >= idx {
				count++
			}
		}
		if count >= majority {
			r.commitIndex = idx
			r.signalApply()
			break
		}
	}
}

// notifyAppliedLocked resolves pending proposals whose index has been applied.
// Must be called WITHOUT r.mu held (it acquires it internally).
func (r *Raft) notifyApplied(idx int64) {
	r.mu.Lock()
	if pp, ok := r.pending[idx]; ok {
		select {
		case pp.done <- nil:
		default:
		}
		delete(r.pending, idx)
	}
	r.mu.Unlock()
}

// applyLoop applies committed entries to the state machine (separate goroutine).
func (r *Raft) applyLoop() {
	for {
		select {
		case <-r.stopCh:
			return
		case <-r.applyCh:
		case <-time.After(10 * time.Millisecond):
		}

		r.mu.Lock()
		for r.lastApplied < r.commitIndex {
			r.lastApplied++
			appliedIdx := r.lastApplied
			si := r.logicalToSlice(appliedIdx)
			if si < 0 || si >= int64(len(r.log)) {
				continue
			}
			cmd := r.log[si].Command
			r.mu.Unlock()
			if r.cfg.Apply != nil && len(cmd) > 0 {
				if err := r.cfg.Apply(cmd); err != nil {
					log.Printf("[raft %s] apply error at index %d: %v", r.cfg.ID, appliedIdx, err)
				}
			}
			// Notify Propose() callers AFTER the entry is applied, ensuring
			// that a GET immediately after PUT sees the written value.
			r.notifyApplied(appliedIdx)
			r.mu.Lock()
		}
		r.mu.Unlock()
	}
}

// ---- Helpers ----

// becomeFollower transitions the node to Follower. Call with r.mu held.
func (r *Raft) becomeFollower(term int64, leaderID string) {
	r.role = Follower
	r.currentTerm = term
	r.votedFor = ""
	r.leaderID = leaderID
	r.persistState()
}

func (r *Raft) signalHeartbeatReset() {
	select {
	case r.heartbeatReset <- struct{}{}:
	default:
	}
}

func (r *Raft) signalApply() {
	select {
	case r.applyCh <- struct{}{}:
	default:
	}
}

func (r *Raft) electionTimeout() time.Duration {
	min := r.cfg.ElectionTimeoutMin
	max := r.cfg.ElectionTimeoutMax
	return min + time.Duration(rand.Int63n(int64(max-min)))
}

// lastLogIndex returns the logical index of the last log entry.
// Must be called with r.mu held.
func (r *Raft) lastLogIndex() int64 {
	return r.log[len(r.log)-1].Index
}

// lastLogTerm returns the term of the last log entry.
// Must be called with r.mu held.
func (r *Raft) lastLogTerm() int64 {
	return r.log[len(r.log)-1].Term
}

// logicalToSlice converts a logical log index to a slice index.
// The sentinel sits at slice 0 with logical index = snapIndex.
func (r *Raft) logicalToSlice(logicalIdx int64) int64 {
	return logicalIdx - r.snapIndex
}

func (r *Raft) persistState() {
	if r.w == nil {
		return
	}
	if err := r.w.SaveState(r.currentTerm, r.votedFor); err != nil {
		log.Printf("[raft %s] WAL SaveState: %v", r.cfg.ID, err)
	}
}

func (r *Raft) persistEntries(entries []raftpb.LogEntry) {
	if r.w == nil {
		return
	}
	walEs := make([]wal.LogEntry, len(entries))
	for i, e := range entries {
		walEs[i] = wal.LogEntry{Index: e.Index, Term: e.Term, Command: e.Command}
	}
	if err := r.w.AppendEntries(walEs); err != nil {
		log.Printf("[raft %s] WAL AppendEntries: %v", r.cfg.ID, err)
	}
}
