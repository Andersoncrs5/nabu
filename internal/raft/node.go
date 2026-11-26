package raft

import (
	"log/slog"
	"sync"
)


type Node struct {

	id        string
	peers     []string
	transport Transport
	storage   Storage
	applyCh   chan<- ApplyMsg
	logger    *slog.Logger

	mu sync.Mutex

	currentTerm uint64

	votedFor string

	log []LogEntry

	
	commitIndex uint64

	lastApplied uint64

	nextIndex map[string]uint64

	matchIndex map[string]uint64

	role     Role
	leaderID string
}