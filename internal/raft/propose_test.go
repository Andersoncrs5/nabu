package raft

import (
	"errors"
	"log/slog"
	"testing"
)

func TestProposeNotLeader(t *testing.T) {
	for _, role := range []Role{Follower, Candidate} {
		n := &Node{role: role, log: []LogEntry{{}}, logger: slog.Default()}

		_, _, err := n.Propose([]byte("x"))
		if !errors.Is(err, ErrNotLeader) {
			t.Errorf("role %v: err = %v, want ErrNotLeader", role, err)
		}
		if len(n.log) != 1 {
			t.Errorf("role %v: log grew to %d entries, want 1 (only sentinel)", role, len(n.log))
		}
	}
}

func TestProposeLeaderAppends(t *testing.T) {
	// peers não vazio: sem isso o quorum é 1 e o Propose commitaria na hora.
	n := &Node{role: Leader, currentTerm: 3, peers: []string{"n2", "n3"},
		log: []LogEntry{{}}, logger: slog.Default()}

	for want := uint64(1); want <= 3; want++ {
		index, term, err := n.Propose([]byte("cmd"))
		if err != nil {
			t.Fatalf("Propose: %v", err)
		}
		if index != want || term != 3 {
			t.Errorf("Propose = (%d, %d), want (%d, 3)", index, term, want)
		}
	}
	if n.commitIndex != 0 {
		t.Errorf("commitIndex = %d, want 0 (no follower confirmed yet)", n.commitIndex)
	}
}

func TestProposeCopiesCommand(t *testing.T) {
	n := &Node{role: Leader, currentTerm: 1, peers: []string{"n2", "n3"},
		log: []LogEntry{{}}, logger: slog.Default()}

	buf := []byte("set a 1")
	index, _, _ := n.Propose(buf)
	copy(buf, "XXXXXXX") // chamador reutiliza o buffer

	if got := string(n.log[index].Command); got != "set a 1" {
		t.Errorf("log entry changed with caller's buffer: got %q", got)
	}
}
