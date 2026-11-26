// Package rafttest fornece uma rede e um storage em memória e helpers de
// cluster para testar o pacote raft sem sockets nem disco.
package rafttest

import (
	"context"
	"errors"
	"sync"

	"github.com/Andersoncrs5/nabu/internal/raft"
)

// ErrUnreachable simula falha de rede: peer desconectado ou inexistente.
var ErrUnreachable = errors.New("rafttest: peer unreachable")

// Handler é o lado de ENTRADA de um nó: o que a rede chama quando um RPC
// chega. Definido aqui porque é o rafttest que consome; *raft.Node satisfaz.
type Handler interface {
	HandleRequestVote(args *raft.RequestVoteArgs) *raft.RequestVoteReply
	HandleAppendEntries(args *raft.AppendEntriesArgs) *raft.AppendEntriesReply
}

type Network struct {
	mu           sync.Mutex
	handlers     map[string]Handler
	disconnected map[string]bool
}

func NewNetwork() *Network {
	return &Network{
		handlers:     make(map[string]Handler),
		disconnected: make(map[string]bool),
	}
}

func (nw *Network) Register(id string, h Handler) {
	nw.mu.Lock()
	defer nw.mu.Unlock()
	nw.handlers[id] = h
}

func (nw *Network) Disconnect(id string) {
	nw.mu.Lock()
	defer nw.mu.Unlock()
	nw.disconnected[id] = true
}

func (nw *Network) Reconnect(id string) {
	nw.mu.Lock()
	defer nw.mu.Unlock()
	delete(nw.disconnected, id)
}

func (nw *Network) IsConnected(id string) bool {
	nw.mu.Lock()
	defer nw.mu.Unlock()
	return !nw.disconnected[id]
}

func (nw *Network) Transport(from string) raft.Transport {
	return &transport{nw: nw, from: from}
}

func (nw *Network) route(from, to string) (Handler, bool) {
	nw.mu.Lock()
	defer nw.mu.Unlock()
	if nw.disconnected[from] || nw.disconnected[to] {
		return nil, false
	}
	h, ok := nw.handlers[to]
	return h, ok
}

type transport struct {
	nw   *Network
	from string
}

func (t *transport) RequestVote(ctx context.Context, peer string, args *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	argsCopy := *args
	return call(ctx, t, peer, func(h Handler) *raft.RequestVoteReply {
		return h.HandleRequestVote(&argsCopy)
	})
}

func (t *transport) AppendEntries(ctx context.Context, peer string, args *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	argsCopy := *args
	argsCopy.Entries = copyLog(args.Entries) // entradas e comandos próprios
	return call(ctx, t, peer, func(h Handler) *raft.AppendEntriesReply {
		return h.HandleAppendEntries(&argsCopy)
	})
}

// call entrega o RPC em goroutine própria para respeitar o ctx (timeout).
// Se o ctx expirar, o receptor ainda pode processar o pedido, mas a
// resposta se perde: exatamente o que acontece numa rede real.
func call[R any](ctx context.Context, t *transport, peer string, invoke func(Handler) *R) (*R, error) {
	h, ok := t.nw.route(t.from, peer)
	if !ok {
		return nil, ErrUnreachable
	}

	done := make(chan *R, 1) // buffer 1: a goroutine nunca fica presa se ninguém ler
	go func() { done <- invoke(h) }()

	select {
	case reply := <-done:
		// A resposta também precisa "voltar pela rede".
		if _, ok := t.nw.route(t.from, peer); !ok {
			return nil, ErrUnreachable
		}
		return reply, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
