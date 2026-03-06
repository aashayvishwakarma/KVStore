package kv

import "sync"

type StateMachine struct {
  mu sync.RWMutex
  m  map[string]string
  closed bool
}

func NewStateMachine() *StateMachine {
  return &StateMachine{m: map[string]string{}}
}

func (s *StateMachine) Apply(commandBytes []byte) error {
  cmd, err := Decode(commandBytes)
  if err != nil { return err }

  s.mu.Lock()
  defer s.mu.Unlock()

  switch cmd.Op {
  case OpPut:
    s.m[cmd.Key] = cmd.Value
  default:
    // ignore unknown ops for now
  }
  return nil
}

func (s *StateMachine) Get(key string) (string, bool) {
  s.mu.RLock()
  defer s.mu.RUnlock()
  v, ok := s.m[key]
  return v, ok
}

func (s *StateMachine) Close() {
  s.mu.Lock()
  s.closed = true
  s.mu.Unlock()
}
