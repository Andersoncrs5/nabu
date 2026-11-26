package raft

import (
	"context"
	"math/rand/v2"
	"time"
)

func (n *Node) lastLogIndex() uint64 {
	return uint64(len(n.log) - 1)
}

func (n *Node) lastLogTerm() uint64 {
	return n.log[len(n.log)-1].Term
}

func (n *Node) quorum() int {
	return (len(n.peers)+1)/2 + 1
}

func (n *Node) resetElectionTimer() {
	spread := n.electionTimeoutMax - n.electionTimeoutMin
	n.electionDeadline = time.Now().Add(n.electionTimeoutMin + rand.N(spread))
}

func (n *Node) becomeFollower(term uint64) {
	if term > n.currentTerm {
		n.currentTerm = term
		n.votedFor = ""
		n.persist()
	}
	if n.role == Leader {
		n.resetElectionTimer()
	}
	n.setRole(Follower)
	n.leaderID = ""
	n.logger.Info("became follower", "term", n.currentTerm)
}

func (n *Node) isLogUpToDate(lastIndex, lastTerm uint64) bool {
	myTerm := n.lastLogTerm()
	if lastTerm != myTerm {
		return lastTerm > myTerm
	}
	return lastIndex >= n.lastLogIndex()
}

func (n *Node) HandleRequestVote(args *RequestVoteArgs) *RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	if args.Term > n.currentTerm {
		n.becomeFollower(args.Term)
	}

	reply := &RequestVoteReply{Term: n.currentTerm}

	if args.Term < n.currentTerm {
		n.logger.Debug("vote denied: stale term",
			"term", n.currentTerm, "candidate", args.CandidateID, "candidate_term", args.Term)
		return reply
	}

	canVote := n.votedFor == "" || n.votedFor == args.CandidateID
	if canVote && n.isLogUpToDate(args.LastLogIndex, args.LastLogTerm) {
		n.votedFor = args.CandidateID
		n.persist()
		n.resetElectionTimer()
		reply.VoteGranted = true
	}

	n.logger.Debug("RequestVote handled",
		"term", n.currentTerm, "candidate", args.CandidateID, "granted", reply.VoteGranted)
	return reply
}

func (n *Node) ticker(ctx context.Context) {
	t := time.NewTicker(10 * time.Millisecond)
	defer t.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}

		n.mu.Lock()
		if n.role != Leader && time.Now().After(n.electionDeadline) {
			n.startElection(ctx)
		}
		n.mu.Unlock()
	}
}

func (n *Node) startElection(ctx context.Context) {
	n.currentTerm++
	n.setRole(Candidate)
	n.votedFor = n.id
	n.leaderID = ""
	n.persist()
	n.resetElectionTimer()
	n.metrics.ElectionStarted(n.currentTerm)

	args := &RequestVoteArgs{
		Term:         n.currentTerm,
		CandidateID:  n.id,
		LastLogIndex: n.lastLogIndex(),
		LastLogTerm:  n.lastLogTerm(),
	}
	n.logger.Info("starting election", "term", args.Term)

	votes := 1
	if votes >= n.quorum() {
		n.becomeLeader(ctx)
		return
	}

	for _, peer := range n.peers {
		n.wg.Add(1)
		go func() {
			defer n.wg.Done()
			n.requestVote(ctx, peer, args, &votes)
		}()
	}
}

func (n *Node) requestVote(ctx context.Context, peer string, args *RequestVoteArgs, votes *int) {
	rpcCtx, cancel := context.WithTimeout(ctx, n.rpcTimeout)
	defer cancel()

	start := time.Now()
	reply, err := n.transport.RequestVote(rpcCtx, peer, args)
	n.metrics.RequestVoteSent(peer, time.Since(start), rpcResult(err, err == nil && reply.VoteGranted))
	if err != nil {
		n.logger.Debug("RequestVote failed", "term", args.Term, "peer", peer, "err", err)
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	if reply.Term > n.currentTerm {
		n.becomeFollower(reply.Term)
		return
	}

	if n.role != Candidate || n.currentTerm != args.Term {
		return
	}

	if !reply.VoteGranted {
		return
	}
	*votes++
	if *votes >= n.quorum() {
		n.becomeLeader(ctx)
	}
}

func (n *Node) becomeLeader(ctx context.Context) {
	n.setRole(Leader)
	n.leaderID = n.id

	next := n.lastLogIndex() + 1
	n.nextIndex = make(map[string]uint64, len(n.peers))
	n.matchIndex = make(map[string]uint64, len(n.peers))
	for _, p := range n.peers {
		n.nextIndex[p] = next
		n.matchIndex[p] = 0
	}

	n.logger.Info("became leader", "term", n.currentTerm, "last_index", n.lastLogIndex())

	term := n.currentTerm
	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		n.leaderLoop(ctx, term)
	}()
}