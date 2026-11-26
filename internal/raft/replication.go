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
		return &AppendEntriesReply{Term: n.currentTerm}
	}

	switch {
	case args.Term > n.currentTerm:
		n.becomeFollower(args.Term)
	case n.role == Candidate:
		n.becomeFollower(args.Term)
	case n.role == Leader:
		n.logger.Error("two leaders in the same term",
			"term", n.currentTerm, "other_leader", args.LeaderID)
		return &AppendEntriesReply{Term: n.currentTerm}
	}

	n.leaderID = args.LeaderID

	n.resetElectionTimer()
	reply := &AppendEntriesReply{Term: n.currentTerm}

	if args.PrevLogIndex > n.lastLogIndex() {
		reply.ConflictIndex = n.lastLogIndex() + 1
		return reply
	}
	if t := n.log[args.PrevLogIndex].Term; t != args.PrevLogTerm {
		i := args.PrevLogIndex
		for i > 1 && n.log[i-1].Term == t {
			i--
		}
		reply.ConflictIndex = i
		return reply
	}

	changed := false
	for i, entry := range args.Entries {
		idx := args.PrevLogIndex + 1 + uint64(i)
		if idx <= n.lastLogIndex() && n.log[idx].Term == entry.Term {
			continue
		}
		n.log = append(n.log[:idx], cloneEntries(args.Entries[i:])...)
		changed = true
		break
	}
	if changed {
		n.persist()
	}

	if args.LeaderCommit > n.commitIndex {
		lastNew := args.PrevLogIndex + uint64(len(args.Entries))
		if c := min(args.LeaderCommit, lastNew); c > n.commitIndex {
			n.commitIndex = c
			notify(n.applyNotify)
		}
	}

	reply.Success = true
	return reply
}

func cloneEntries(entries []LogEntry) []LogEntry {
	return append([]LogEntry(nil), entries...)
}

func (n *Node) leaderLoop(ctx context.Context, term uint64) {
	if !n.broadcastAppendEntries(ctx, term) {
		return
	}

	t := time.NewTicker(n.heartbeatInterval)
	defer t.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		case <-n.replicateNow:
		}
		if !n.broadcastAppendEntries(ctx, term) {
			return
		}
	}
}

func (n *Node) broadcastAppendEntries(ctx context.Context, term uint64) bool {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.role != Leader || n.currentTerm != term {
		return false
	}

	for _, peer := range n.peers {
		next := n.nextIndex[peer]
		prev := next - 1
		args := &AppendEntriesArgs{
			Term:         term,
			LeaderID:     n.id,
			PrevLogIndex: prev,
			PrevLogTerm:  n.log[prev].Term,
			Entries:      cloneEntries(n.log[next:]),
			LeaderCommit: n.commitIndex,
		}

		n.wg.Add(1)
		go func() {
			defer n.wg.Done()
			n.sendAppendEntries(ctx, peer, args)
		}()
	}
	return true
}

func (n *Node) sendAppendEntries(ctx context.Context, peer string, args *AppendEntriesArgs) {
	rpcCtx, cancel := context.WithTimeout(ctx, n.rpcTimeout)
	defer cancel()

	start := time.Now()
	reply, err := n.transport.AppendEntries(rpcCtx, peer, args)
	n.metrics.AppendEntriesSent(peer, len(args.Entries), time.Since(start), rpcResult(err, err == nil && reply.Success))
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

	if n.role != Leader || n.currentTerm != args.Term {
		return
	}

	if reply.Success {
		match := args.PrevLogIndex + uint64(len(args.Entries))
		if match > n.matchIndex[peer] {
			n.matchIndex[peer] = match
		}
		n.nextIndex[peer] = n.matchIndex[peer] + 1
		n.advanceCommitIndex()
		return
	}

	if n.nextIndex[peer] == args.PrevLogIndex+1 {
		next := max(reply.ConflictIndex, 1)
		next = min(next, args.PrevLogIndex)
		n.nextIndex[peer] = max(next, 1)
		notify(n.replicateNow)
	}
}

func (n *Node) advanceCommitIndex() {
	for N := n.lastLogIndex(); N > n.commitIndex; N-- {
		if n.log[N].Term != n.currentTerm {
			return
		}
		count := 1
		for _, p := range n.peers {
			if n.matchIndex[p] >= N {
				count++
			}
		}
		if count >= n.quorum() {
			n.commitIndex = N
			n.logger.Debug("commit advanced", "term", n.currentTerm, "index", N)
			notify(n.applyNotify)
			return
		}
	}
}