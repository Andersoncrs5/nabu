package raft

import "context"

// Transport envia RPCs do Raft a outros nós (lado de saída).
// O lado de entrada são os métodos Handle* do Node, chamados pela
// implementação concreta quando um RPC chega.
//
// Um error significa que não houve resposta (rede, timeout, peer fora);
// nunca é usado para "voto negado" ou "log inconsistente", que são
// respostas válidas.
type Transport interface {
	RequestVote(ctx context.Context, peer string, args *RequestVoteArgs) (*RequestVoteReply, error)
	AppendEntries(ctx context.Context, peer string, args *AppendEntriesArgs) (*AppendEntriesReply, error)
}
