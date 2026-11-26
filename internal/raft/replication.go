package raft

import (
	"context"
	"time"
)

func (n *Node) HandleAppendEntries(args *AppendEntriesArgs) *AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	if args.Term < n.currentTerm {
		n.logger.Debug("AppendEntries rejected: stale term",
			"term", n.currentTerm, "leader", args.LeaderID, "leader_term", args.Term)
		return &AppendEntriesReply{Term: n.currentTerm, Success: false}
	}

	switch {
	case args.Term > n.currentTerm:
		n.becomeFollower(args.Term)
	case n.role == Candidate:
		n.becomeFollower(args.Term)
	case n.role == Leader:
		n.logger.Error("two leaders in the same term",
			"term", n.currentTerm, "other_leader", args.LeaderID)
		return &AppendEntriesReply{Term: n.currentTerm, Success: false}
	}
	
	n.leaderID = args.LeaderID
	n.resetElectionTimer()

	return &AppendEntriesReply{Term: n.currentTerm, Success: true}
}

func (n *Node) heartbeatLoop(ctx context.Context, term uint64) {
	if !n.sendHeartbeats(ctx, term) {
		return
	}

	t := time.NewTicker(n.heartbeatInterval)
	defer t.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if !n.sendHeartbeats(ctx, term) {
			return
		}
	}
}

func (n *Node) sendHeartbeats(ctx context.Context, term uint64) bool {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.role != Leader || n.currentTerm != term {
		return false
	}

	for _, peer := range n.peers {
		prev := n.nextIndex[peer] - 1
		args := &AppendEntriesArgs{
			Term:         term,
			LeaderID:     n.id,
			PrevLogIndex: prev,
			PrevLogTerm:  n.log[prev].Term,
			Entries:      nil, 
			LeaderCommit: n.commitIndex,
		}

		n.wg.Add(1)
		go func() {
			defer n.wg.Done()
			n.sendHeartbeat(ctx, peer, args)
		}()
	}
	return true
}

func (n *Node) sendHeartbeat(ctx context.Context, peer string, args *AppendEntriesArgs) {
	rpcCtx, cancel := context.WithTimeout(ctx, n.rpcTimeout)
	defer cancel()

	reply, err := n.transport.AppendEntries(rpcCtx, peer, args) // SEM lock
	if err != nil {
		n.logger.Debug("AppendEntries failed", "term", args.Term, "peer", peer, "err", err)
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	if reply.Term > n.currentTerm {
		n.becomeFollower(reply.Term)
		return
	}

}