package raft

import "fmt"

type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	default:
		return fmt.Sprintf("Role(%d)", int(r))
	}
}

type LogEntry struct {
	Term    uint64
	Command []byte
}

type ApplyMsg struct {
	Index   uint64
	Term    uint64
	Command []byte
}