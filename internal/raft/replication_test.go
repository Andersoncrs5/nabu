package raft

import (
	"log/slog"
	"slices"
	"testing"
	"time"
)

// logFromTerms monta um log com sentinela a partir dos termos das entradas.
func logFromTerms(terms []uint64) []LogEntry {
	log := []LogEntry{{}}
	for _, t := range terms {
		log = append(log, LogEntry{Term: t})
	}
	return log
}

// termsOf devolve os termos das entradas (sem o sentinela).
func termsOf(log []LogEntry) []uint64 {
	out := make([]uint64, 0, len(log)-1)
	for _, e := range log[1:] {
		out = append(out, e.Term)
	}
	return out
}

func entries(terms ...uint64) []LogEntry {
	return logFromTerms(terms)[1:]
}

func TestHandleAppendEntriesLog(t *testing.T) {
	tests := []struct {
		name         string
		log          []uint64 // termos das entradas do follower antes
		commitIndex  uint64
		args         AppendEntriesArgs
		wantSuccess  bool
		wantLog      []uint64
		wantCommit   uint64
		wantConflict uint64 // só conferido quando wantSuccess == false
	}{
		{
			name:        "prev além do fim rejeita",
			log:         []uint64{1},
			args:        AppendEntriesArgs{Term: 2, PrevLogIndex: 3, PrevLogTerm: 1},
			wantSuccess: false, wantLog: []uint64{1}, wantCommit: 0, wantConflict: 2,
		},
		{
			name:        "prev com termo diferente rejeita",
			log:         []uint64{1, 1},
			args:        AppendEntriesArgs{Term: 2, PrevLogIndex: 2, PrevLogTerm: 2},
			wantSuccess: false, wantLog: []uint64{1, 1}, wantCommit: 0, wantConflict: 1,
		},
		{
			name:        "conflito pula para o início do termo conflitante",
			log:         []uint64{1, 2, 2, 2},
			args:        AppendEntriesArgs{Term: 3, PrevLogIndex: 4, PrevLogTerm: 3},
			wantSuccess: false, wantLog: []uint64{1, 2, 2, 2}, wantCommit: 0, wantConflict: 2,
		},
		{
			name:        "anexa em log vazio (prev 0 = sentinela)",
			log:         nil,
			args:        AppendEntriesArgs{Term: 1, Entries: entries(1, 1)},
			wantSuccess: true, wantLog: []uint64{1, 1}, wantCommit: 0,
		},
		{
			name:        "anexa no fim",
			log:         []uint64{1},
			args:        AppendEntriesArgs{Term: 2, PrevLogIndex: 1, PrevLogTerm: 1, Entries: entries(2)},
			wantSuccess: true, wantLog: []uint64{1, 2}, wantCommit: 0,
		},
		{
			name:        "conflito trunca e substitui",
			log:         []uint64{1, 1, 2},
			args:        AppendEntriesArgs{Term: 3, PrevLogIndex: 1, PrevLogTerm: 1, Entries: entries(3)},
			wantSuccess: true, wantLog: []uint64{1, 3}, wantCommit: 0,
		},
		{
			name:        "AE atrasado com menos entradas NÃO trunca",
			log:         []uint64{1, 1, 1},
			args:        AppendEntriesArgs{Term: 1, Entries: entries(1)},
			wantSuccess: true, wantLog: []uint64{1, 1, 1}, wantCommit: 0,
		},
		{
			name:        "heartbeat não muda o log",
			log:         []uint64{1, 1},
			args:        AppendEntriesArgs{Term: 1, PrevLogIndex: 2, PrevLogTerm: 1},
			wantSuccess: true, wantLog: []uint64{1, 1}, wantCommit: 0,
		},
		{
			name:        "commit limitado pela última entrada nova",
			log:         nil,
			args:        AppendEntriesArgs{Term: 1, Entries: entries(1, 1), LeaderCommit: 5},
			wantSuccess: true, wantLog: []uint64{1, 1}, wantCommit: 2,
		},
		{
			name:        "commit segue leaderCommit quando é menor",
			log:         []uint64{1, 1, 1},
			args:        AppendEntriesArgs{Term: 1, PrevLogIndex: 3, PrevLogTerm: 1, LeaderCommit: 2},
			wantSuccess: true, wantLog: []uint64{1, 1, 1}, wantCommit: 2,
		},
		{
			name:        "commitIndex nunca diminui",
			log:         []uint64{1, 1, 1, 1},
			commitIndex: 3,
			args:        AppendEntriesArgs{Term: 1, Entries: entries(1), LeaderCommit: 4},
			wantSuccess: true, wantLog: []uint64{1, 1, 1, 1}, wantCommit: 3,
		},
		{
			name:        "commit não avança se a consistência falha",
			log:         []uint64{1},
			args:        AppendEntriesArgs{Term: 1, PrevLogIndex: 5, PrevLogTerm: 1, LeaderCommit: 5},
			wantSuccess: false, wantLog: []uint64{1}, wantCommit: 0, wantConflict: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n := &Node{
				id:                 "n1",
				role:               Follower,
				currentTerm:        tt.args.Term, // mesmo termo: isola as regras de log
				log:                logFromTerms(tt.log),
				commitIndex:        tt.commitIndex,
				logger:             slog.Default(),
				electionTimeoutMin: 150 * time.Millisecond,
				electionTimeoutMax: 300 * time.Millisecond,
			}
			tt.args.LeaderID = "n2"

			reply := n.HandleAppendEntries(&tt.args)

			if reply.Success != tt.wantSuccess {
				t.Errorf("Success = %v, want %v", reply.Success, tt.wantSuccess)
			}
			if !tt.wantSuccess && reply.ConflictIndex != tt.wantConflict {
				t.Errorf("ConflictIndex = %d, want %d", reply.ConflictIndex, tt.wantConflict)
			}
			if got := termsOf(n.log); !slices.Equal(got, tt.wantLog) {
				t.Errorf("log terms = %v, want %v", got, tt.wantLog)
			}
			if n.commitIndex != tt.wantCommit {
				t.Errorf("commitIndex = %d, want %d", n.commitIndex, tt.wantCommit)
			}
		})
	}
}

// Figure 8: o líder NÃO commita por contagem uma entrada de termo antigo,
// mesmo que ela esteja na maioria.
func TestAdvanceCommitIndexFigure8(t *testing.T) {
	tests := []struct {
		name       string
		log        []uint64
		term       uint64
		match      map[string]uint64
		wantCommit uint64
	}{
		{
			name:       "entrada do termo atual na maioria commita",
			log:        []uint64{1, 2},
			term:       2,
			match:      map[string]uint64{"n2": 2, "n3": 0},
			wantCommit: 2,
		},
		{
			name:       "entrada de termo antigo na maioria NÃO commita (Figure 8)",
			log:        []uint64{1, 2},
			term:       4,
			match:      map[string]uint64{"n2": 2, "n3": 2},
			wantCommit: 0,
		},
		{
			name:       "entrada do termo atual commita as antigas junto",
			log:        []uint64{2, 2, 4},
			term:       4,
			match:      map[string]uint64{"n2": 3, "n3": 1},
			wantCommit: 3,
		},
		{
			name:       "sem maioria não commita",
			log:        []uint64{3, 3},
			term:       3,
			match:      map[string]uint64{"n2": 0, "n3": 0},
			wantCommit: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n := &Node{
				id:          "n1",
				peers:       []string{"n2", "n3"},
				role:        Leader,
				currentTerm: tt.term,
				log:         logFromTerms(tt.log),
				matchIndex:  tt.match,
				logger:      slog.Default(),
			}
			n.advanceCommitIndex()
			if n.commitIndex != tt.wantCommit {
				t.Errorf("commitIndex = %d, want %d", n.commitIndex, tt.wantCommit)
			}
		})
	}
}
