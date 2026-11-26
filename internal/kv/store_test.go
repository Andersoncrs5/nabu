package kv

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/Andersoncrs5/nabu/internal/raft"
)

// fakeRaft simula o raft: cada Propose vira, logo depois, uma ApplyMsg.
// applyTerm permite simular "outra entrada ocupou o índice".
type fakeRaft struct {
	mu        sync.Mutex
	applyCh   chan raft.ApplyMsg
	index     uint64
	term      uint64
	leader    bool
	applyTerm uint64 // 0 = aplica com o mesmo termo do Propose
}

func (f *fakeRaft) Propose(cmd []byte) (uint64, uint64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.leader {
		return 0, 0, raft.ErrNotLeader
	}
	f.index++
	msg := raft.ApplyMsg{Index: f.index, Term: f.term, Command: cmd}
	if f.applyTerm != 0 {
		msg.Term = f.applyTerm
	}
	go func() { f.applyCh <- msg }()
	return f.index, f.term, nil
}

func newTestStore(t *testing.T, f *fakeRaft) *Store {
	t.Helper()
	f.applyCh = make(chan raft.ApplyMsg)
	s := New(f, nil)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go s.Run(ctx, f.applyCh)
	return s
}

func TestSetGetDelete(t *testing.T) {
	s := newTestStore(t, &fakeRaft{leader: true, term: 1})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	if err := s.Set(ctx, "a", "1"); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if v, found, err := s.Get(ctx, "a"); err != nil || !found || v != "1" {
		t.Fatalf("Get after Set = (%q, %v, %v), want (\"1\", true, nil)", v, found, err)
	}
	if err := s.Delete(ctx, "a"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, found, err := s.Get(ctx, "a"); err != nil || found {
		t.Fatalf("Get after Delete: found=%v err=%v, want found=false", found, err)
	}
}

func TestNotLeader(t *testing.T) {
	s := newTestStore(t, &fakeRaft{leader: false})
	err := s.Set(context.Background(), "a", "1")
	if !errors.Is(err, ErrNotLeader) {
		t.Fatalf("err = %v, want ErrNotLeader", err)
	}
}

func TestLeadershipLost(t *testing.T) {
	// O índice proposto é aplicado com outro termo: o comando se perdeu.
	s := newTestStore(t, &fakeRaft{leader: true, term: 2, applyTerm: 3})
	err := s.Set(context.Background(), "a", "1")
	if !errors.Is(err, ErrLeadershipLost) {
		t.Fatalf("err = %v, want ErrLeadershipLost", err)
	}
}

func TestTimeoutIsUnknown(t *testing.T) {
	f := &fakeRaft{leader: true, term: 1}
	f.applyCh = make(chan raft.ApplyMsg) // ninguém consome: nunca aplica
	s := New(f, nil)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	err := s.Set(ctx, "a", "1")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want context.DeadlineExceeded", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.waiters) != 0 {
		t.Errorf("waiter leaked after timeout: %d left", len(s.waiters))
	}
}
