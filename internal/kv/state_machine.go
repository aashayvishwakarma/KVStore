package kv

import (
	"encoding/json"
	"sync"
)

type StateMachine struct {
	mu     sync.RWMutex
	m      map[string]string
	closed bool
}

func NewStateMachine() *StateMachine {
	return &StateMachine{m: map[string]string{}}
}

func (s *StateMachine) Apply(commandBytes []byte) error {
	cmd, err := Decode(commandBytes)
	if err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	switch cmd.Op {
	case OpPut:
		s.m[cmd.Key] = cmd.Value
	default:
		// ignore unknown ops
	}
	return nil
}

func (s *StateMachine) Get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.m[key]
	return v, ok
}

// Snapshot serialises the full KV map so Raft can persist it.
func (s *StateMachine) Snapshot() ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return json.Marshal(s.m)
}

// Restore replaces the KV map with the data from a snapshot.
func (s *StateMachine) Restore(data []byte) error {
	var m map[string]string
	if err := json.Unmarshal(data, &m); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.m = m
	return nil
}

func (s *StateMachine) Close() {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
}
