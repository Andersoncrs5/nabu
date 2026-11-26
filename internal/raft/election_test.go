package raft

import (
	"log/slog"
	"testing"
	"time"
)

func TestHandleRequestVote(t *testing.T) {
	tests := []struct {
		name        string
		currentTerm uint64
		votedFor    string
		log         []LogEntry
		args        RequestVoteArgs
		wantGranted bool
		wantTerm    uint64
		wantVoted   string
	}{
		{
			name:        "termo velho nega",
			currentTerm: 5,
			log:         []LogEntry{{}},
			args:        RequestVoteArgs{Term: 4, CandidateID: "n2"},
			wantGranted: false, wantTerm: 5, wantVoted: "",
		},
		{
			name:        "termo maior limpa voto antigo e concede",
			currentTerm: 5, votedFor: "n3",
			log:         []LogEntry{{}},
			args:        RequestVoteArgs{Term: 6, CandidateID: "n2"},
			wantGranted: true, wantTerm: 6, wantVoted: "n2",
		},
		{
			name:        "mesmo termo, já votou em outro, nega",
			currentTerm: 5, votedFor: "n3",
			log:         []LogEntry{{}},
			args:        RequestVoteArgs{Term: 5, CandidateID: "n2"},
			wantGranted: false, wantTerm: 5, wantVoted: "n3",
		},
		{
			name:        "mesmo termo, retry do mesmo candidato, concede",
			currentTerm: 5, votedFor: "n2",
			log:         []LogEntry{{}},
			args:        RequestVoteArgs{Term: 5, CandidateID: "n2"},
			wantGranted: true, wantTerm: 5, wantVoted: "n2",
		},
		{
			name:        "último termo do candidato menor nega (mesmo com log mais longo)",
			currentTerm: 5,
			log:         []LogEntry{{}, {Term: 3}},
			args:        RequestVoteArgs{Term: 5, CandidateID: "n2", LastLogIndex: 5, LastLogTerm: 2},
			wantGranted: false, wantTerm: 5, wantVoted: "",
		},
		{
			name:        "mesmo último termo, log do candidato mais curto, nega",
			currentTerm: 5,
			log:         []LogEntry{{}, {Term: 1}, {Term: 1}, {Term: 1}},
			args:        RequestVoteArgs{Term: 5, CandidateID: "n2", LastLogIndex: 2, LastLogTerm: 1},
			wantGranted: false, wantTerm: 5, wantVoted: "",
		},
		{
			name:        "logs iguais concede",
			currentTerm: 5,
			log:         []LogEntry{{}, {Term: 1}, {Term: 1}},
			args:        RequestVoteArgs{Term: 5, CandidateID: "n2", LastLogIndex: 2, LastLogTerm: 1},
			wantGranted: true, wantTerm: 5, wantVoted: "n2",
		},
		{
			name:        "termo maior com log desatualizado: adota termo E nega",
			currentTerm: 5, votedFor: "n3",
			log:         []LogEntry{{}, {Term: 3}},
			args:        RequestVoteArgs{Term: 6, CandidateID: "n2", LastLogIndex: 1, LastLogTerm: 2},
			wantGranted: false, wantTerm: 6, wantVoted: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n := &Node{
				id:                 "n1",
				currentTerm:        tt.currentTerm,
				votedFor:           tt.votedFor,
				log:                tt.log,
				logger:             slog.Default(),
				electionTimeoutMin: 150 * time.Millisecond,
				electionTimeoutMax: 300 * time.Millisecond,
			}

			reply := n.HandleRequestVote(&tt.args)

			if reply.VoteGranted != tt.wantGranted {
				t.Errorf("VoteGranted = %v, want %v", reply.VoteGranted, tt.wantGranted)
			}
			if reply.Term != tt.wantTerm {
				t.Errorf("reply.Term = %d, want %d", reply.Term, tt.wantTerm)
			}
			if n.currentTerm != tt.wantTerm {
				t.Errorf("currentTerm = %d, want %d", n.currentTerm, tt.wantTerm)
			}
			if n.votedFor != tt.wantVoted {
				t.Errorf("votedFor = %q, want %q", n.votedFor, tt.wantVoted)
			}
		})
	}
}
