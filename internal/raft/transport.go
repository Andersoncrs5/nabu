package raft

import "context"

type Transport interface{
		RequestVote(ctx context.Context, peer string, args *RequestVoteArgs) (*RequestVoteReply, error)
}