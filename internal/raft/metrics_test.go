package raft_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/Andersoncrs5/nabu/internal/raft"
	"github.com/Andersoncrs5/nabu/internal/raft/rafttest"
)

type recMetrics struct {
	mu        sync.Mutex
	elections int
	roles     []raft.Role
	persists  int
}

func (m *recMetrics) ElectionStarted(uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.elections++
}

func (m *recMetrics) RoleChanged(_, to raft.Role) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.roles = append(m.roles, to)
}

func (m *recMetrics) RequestVoteSent(string, time.Duration, raft.RPCResult)        {}
func (m *recMetrics) AppendEntriesSent(string, int, time.Duration, raft.RPCResult) {}

func (m *recMetrics) Persisted(time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.persists++
}

type noTransport struct{}

func (noTransport) RequestVote(context.Context, string, *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	return nil, errors.New("no peers")
}

func (noTransport) AppendEntries(context.Context, string, *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	return nil, errors.New("no peers")
}

func TestMetricsAndStatsSingleNode(t *testing.T) {
	m := &recMetrics{}
	applyCh := make(chan raft.ApplyMsg, 16)
	n, err := raft.NewNode(raft.Config{
		ID:        "n1",
		Transport: noTransport{},
		Storage:   rafttest.NewMemoryStorage(),
		ApplyCh:   applyCh,
		Metrics:   m,
		Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	n.Start()
	t.Cleanup(n.Stop)

	deadline := time.Now().Add(2 * time.Second)
	for {
		if _, leader := n.State(); leader {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("single node never became leader")
		}
		time.Sleep(10 * time.Millisecond)
	}

	idx, _, err := n.Propose([]byte("x"))
	if err != nil {
		t.Fatal(err)
	}
	select {
	case msg := <-applyCh:
		if msg.Index != idx {
			t.Fatalf("applied index %d, want %d", msg.Index, idx)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("command never applied")
	}

	s := n.Stats()
	if s.Role != raft.Leader || s.LeaderID != "n1" || s.Term == 0 {
		t.Errorf("stats = %+v, want leader n1 with term > 0", s)
	}
	if s.CommitIndex < idx || s.LastApplied < idx || s.LastLogIndex < idx {
		t.Errorf("stats indexes = %+v, want >= %d", s, idx)
	}
	if s.MatchIndex == nil {
		t.Error("leader stats must have a MatchIndex map")
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.elections < 1 {
		t.Errorf("elections = %d, want >= 1", m.elections)
	}
	if !slices.Contains(m.roles, raft.Candidate) || !slices.Contains(m.roles, raft.Leader) {
		t.Errorf("role transitions = %v, want candidate and leader", m.roles)
	}
	if m.persists < 2 {
		t.Errorf("persists = %d, want >= 2", m.persists)
	}
}