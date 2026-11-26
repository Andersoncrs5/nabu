// Package netrpc é o transporte real do v1: RPCs do Raft sobre TCP com
// net/rpc (biblioteca padrão, codificação gob).
package netrpc

import (
	"context"
	"fmt"
	"net"
	"net/rpc"
	"sync"
	"time"

	"github.com/Andersoncrs5/nabu/internal/raft"
)

// Handler é o lado de entrada de um nó; *raft.Node satisfaz.
// Definida aqui porque é o netrpc que consome.
type Handler interface {
	HandleRequestVote(args *raft.RequestVoteArgs) *raft.RequestVoteReply
	HandleAppendEntries(args *raft.AppendEntriesArgs) *raft.AppendEntriesReply
}

// ---------- Servidor ----------

// service adapta o Handler à assinatura que o net/rpc exige:
// método exportado, (args *T, reply *R) error.
type service struct{ h Handler }

func (s *service) RequestVote(args *raft.RequestVoteArgs, reply *raft.RequestVoteReply) error {
	*reply = *s.h.HandleRequestVote(args)
	return nil
}

func (s *service) AppendEntries(args *raft.AppendEntriesArgs, reply *raft.AppendEntriesReply) error {
	*reply = *s.h.HandleAppendEntries(args)
	return nil
}

// Server recebe RPCs do Raft num endereço TCP.
// Usa rpc.NewServer() próprio, nunca o servidor global do net/rpc:
// vários nós podem rodar no mesmo processo (testes).
type Server struct {
	ln  net.Listener
	rpc *rpc.Server
}

// Listen abre addr e prepara o servidor; chame Serve para atender.
func Listen(addr string, h Handler) (*Server, error) {
	srv := rpc.NewServer()
	if err := srv.RegisterName("Raft", &service{h: h}); err != nil {
		return nil, fmt.Errorf("netrpc: register: %w", err)
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("netrpc: listen %s: %w", addr, err)
	}
	return &Server{ln: ln, rpc: srv}, nil
}

// Addr é o endereço real (útil com ":0" em testes).
func (s *Server) Addr() string { return s.ln.Addr().String() }

// Serve atende conexões até Close. Bloqueia: rode numa goroutine.
func (s *Server) Serve() {
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return // listener fechado
		}
		go s.rpc.ServeConn(conn)
	}
}

// Close para de aceitar conexões novas.
func (s *Server) Close() error { return s.ln.Close() }

// ---------- Cliente (raft.Transport) ----------

// Transport implementa raft.Transport com uma conexão reaproveitada por
// peer. Se uma chamada falhar, a conexão é descartada e a próxima chamada
// disca de novo.
type Transport struct {
	addrs       map[string]string // peer ID -> endereço TCP
	dialTimeout time.Duration

	mu      sync.Mutex
	clients map[string]*rpc.Client
}

func NewTransport(addrs map[string]string) *Transport {
	return &Transport{
		addrs:       addrs,
		dialTimeout: 100 * time.Millisecond,
		clients:     make(map[string]*rpc.Client),
	}
}

func (t *Transport) RequestVote(ctx context.Context, peer string, args *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	reply := new(raft.RequestVoteReply)
	if err := t.call(ctx, peer, "Raft.RequestVote", args, reply); err != nil {
		return nil, err
	}
	return reply, nil
}

func (t *Transport) AppendEntries(ctx context.Context, peer string, args *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	reply := new(raft.AppendEntriesReply)
	if err := t.call(ctx, peer, "Raft.AppendEntries", args, reply); err != nil {
		return nil, err
	}
	return reply, nil
}

// Close fecha todas as conexões.
func (t *Transport) Close() {
	t.mu.Lock()
	defer t.mu.Unlock()
	for peer, c := range t.clients {
		c.Close()
		delete(t.clients, peer)
	}
}

// call faz a chamada respeitando o ctx. O net/rpc não aceita context,
// então usamos client.Go (assíncrono) e um select.
func (t *Transport) call(ctx context.Context, peer, method string, args, reply any) error {
	client, err := t.client(peer)
	if err != nil {
		return err
	}

	call := client.Go(method, args, reply, make(chan *rpc.Call, 1))
	select {
	case <-call.Done:
		if call.Error != nil {
			// Conexão provavelmente quebrada (peer reiniciou, rede caiu):
			// descartar para a próxima chamada discar de novo.
			t.drop(peer, client)
			return fmt.Errorf("netrpc: %s to %s: %w", method, peer, call.Error)
		}
		return nil
	case <-ctx.Done():
		// A resposta, se vier, cai no canal com buffer e é descartada.
		return ctx.Err()
	}
}

// client devolve a conexão do peer, discando se preciso.
// Disca SEM segurar t.mu: um peer fora do ar não pode travar os outros.
func (t *Transport) client(peer string) (*rpc.Client, error) {
	t.mu.Lock()
	c, ok := t.clients[peer]
	t.mu.Unlock()
	if ok {
		return c, nil
	}

	addr, ok := t.addrs[peer]
	if !ok {
		return nil, fmt.Errorf("netrpc: unknown peer %q", peer)
	}
	conn, err := net.DialTimeout("tcp", addr, t.dialTimeout)
	if err != nil {
		return nil, fmt.Errorf("netrpc: dial %s (%s): %w", peer, addr, err)
	}
	c = rpc.NewClient(conn)

	t.mu.Lock()
	defer t.mu.Unlock()
	if existing, ok := t.clients[peer]; ok {
		// Outra goroutine discou ao mesmo tempo: fica a primeira.
		c.Close()
		return existing, nil
	}
	t.clients[peer] = c
	return c, nil
}

func (t *Transport) drop(peer string, c *rpc.Client) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.clients[peer] == c {
		delete(t.clients, peer)
		c.Close()
	}
}

var _ raft.Transport = (*Transport)(nil) // checagem em tempo de compilação
