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

type RequestVoteArgs struct {
	Term         uint64
	CandidateID  string
	LastLogIndex uint64
	LastLogTerm  uint64
}

type RequestVoteReply struct {
	Term        uint64
	VoteGranted bool
}
type AppendEntriesArgs struct {
	Term         uint64
	LeaderID     string
	PrevLogIndex uint64
	PrevLogTerm  uint64
	Entries      []LogEntry
	LeaderCommit uint64
}

type AppendEntriesReply struct {
	Term    uint64
	Success bool
	ConflictIndex uint64
}

type PersistentState struct {
	CurrentTerm uint64
	VotedFor    string
	Log         []LogEntry
}
