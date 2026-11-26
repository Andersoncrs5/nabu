package raft

import "time"

type Metrics interface {

	ElectionStarted(term uint64)

	RoleChanged(from, to Role)

	RequestVoteSent(peer string, d time.Duration, res RPCResult)

	AppendEntriesSent(peer string, entries int, d time.Duration, res RPCResult)

	Persisted(d time.Duration)
}

type RPCResult string

const (
	RPCOK       RPCResult = "ok"
	RPCRejected RPCResult = "rejected"
	RPCError    RPCResult = "error"
)

func rpcResult(err error, accepted bool) RPCResult {
	switch {
	case err != nil:
		return RPCError
	case accepted:
		return RPCOK
	default:
		return RPCRejected
	}
}

type noopMetrics struct{}

func (noopMetrics) ElectionStarted(uint64)                                  {}
func (noopMetrics) RoleChanged(Role, Role)                                  {}
func (noopMetrics) RequestVoteSent(string, time.Duration, RPCResult)        {}
func (noopMetrics) AppendEntriesSent(string, int, time.Duration, RPCResult) {}
func (noopMetrics) Persisted(time.Duration)                                 {}

type Stats struct {
	ID           string
	Term         uint64
	Role         Role
	LeaderID     string
	LastLogIndex uint64
	CommitIndex  uint64
	LastApplied  uint64

	MatchIndex map[string]uint64
}

func (n *Node) Stats() Stats {
	n.mu.Lock()
	defer n.mu.Unlock()

	s := Stats{
		ID:           n.id,
		Term:         n.currentTerm,
		Role:         n.role,
		LeaderID:     n.leaderID,
		LastLogIndex: n.lastLogIndex(),
		CommitIndex:  n.commitIndex,
		LastApplied:  n.lastApplied,
	}
	if n.role == Leader {
		s.MatchIndex = make(map[string]uint64, len(n.matchIndex))
		for p, m := range n.matchIndex {
			s.MatchIndex[p] = m
		}
	}
	return s
}

func (n *Node) setRole(r Role) {
	if n.role != r {
		n.metrics.RoleChanged(n.role, r)
	}
	n.role = r
}