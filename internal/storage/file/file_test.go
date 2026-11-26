package file

import (
	"bytes"
	"testing"

	"github.com/Andersoncrs5/nabu/internal/raft"
)

func TestLoadEmptyDir(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	st, err := s.Load()
	if err != nil {
		t.Fatalf("Load on empty dir: %v", err)
	}
	if st.CurrentTerm != 0 || st.VotedFor != "" || len(st.Log) != 0 {
		t.Errorf("Load on empty dir = %+v, want zero state", st)
	}
}

func TestSaveLoadRoundTrip(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}

	want := raft.PersistentState{
		CurrentTerm: 7,
		VotedFor:    "n2",
		Log: []raft.LogEntry{
			{}, // sentinela
			{Term: 3, Command: []byte(`{"op":"set","key":"a","value":"1"}`)},
			{Term: 7, Command: []byte(`{"op":"delete","key":"a"}`)},
		},
	}
	if err := s.Save(raft.PersistentState{CurrentTerm: 1}); err != nil {
		t.Fatal(err)
	}
	if err := s.Save(want); err != nil { // o segundo Save substitui o primeiro
		t.Fatal(err)
	}

	// "Reinício": outro Storage no mesmo diretório.
	s2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	got, err := s2.Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got.CurrentTerm != want.CurrentTerm || got.VotedFor != want.VotedFor || len(got.Log) != len(want.Log) {
		t.Fatalf("Load = %+v, want %+v", got, want)
	}
	for i := range want.Log {
		if got.Log[i].Term != want.Log[i].Term || !bytes.Equal(got.Log[i].Command, want.Log[i].Command) {
			t.Errorf("Log[%d] = %+v, want %+v", i, got.Log[i], want.Log[i])
		}
	}
}
