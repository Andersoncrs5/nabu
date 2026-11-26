package raft

import (
	"fmt"
	"time"
)

type Storage interface {
	Save(st PersistentState) error
	Load() (PersistentState, error)
}

func (n *Node) persist() {
	if n.storage == nil {
		return
	}
	start := time.Now()
	err := n.storage.Save(PersistentState{
		CurrentTerm: n.currentTerm,
		VotedFor:    n.votedFor,
		Log:         n.log,
	})
	if err != nil {
		panic(fmt.Sprintf("raft: node %s: persist failed, stopping (fail-stop): %v", n.id, err))
	}
	n.metrics.Persisted(time.Since(start))
}