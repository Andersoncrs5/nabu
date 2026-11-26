package rafttest

import (
	"sync"

	"github.com/Andersoncrs5/nabu/internal/raft"
)

type MemoryStorage struct {
	mu    sync.Mutex
	state raft.PersistentState
	saves int
}

func NewMemoryStorage() *MemoryStorage { return &MemoryStorage{} }

func (s *MemoryStorage) Save(st raft.PersistentState) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	st.Log = copyLog(st.Log)
	s.state = st
	s.saves++
	return nil
}

func (s *MemoryStorage) Load() (raft.PersistentState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.state
	st.Log = copyLog(st.Log)
	return st, nil
}

func (s *MemoryStorage) Saves() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.saves
}

func copyLog(log []raft.LogEntry) []raft.LogEntry {
	if log == nil {
		return nil
	}
	out := make([]raft.LogEntry, len(log))
	for i, e := range log {
		out[i] = raft.LogEntry{Term: e.Term, Command: append([]byte(nil), e.Command...)}
	}
	return out
}
