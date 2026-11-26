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

type Handler interface {
	HandleRequestVote(args *raft.RequestVoteArgs) *raft.RequestVoteReply
	HandleAppendEntries(args *raft.AppendEntriesArgs) *raft.AppendEntriesReply
}


type service struct{ h Handler }

func (s *service) RequestVote(args *raft.RequestVoteArgs, reply *raft.RequestVoteReply) error {
	*reply = *s.h.HandleRequestVote(args)
	return nil
}

func (s *service) AppendEntries(args *raft.AppendEntriesArgs, reply *raft.AppendEntriesReply) error {
	*reply = *s.h.HandleAppendEntries(args)
	return nil
}

type Server struct {
	ln  net.Listener
	rpc *rpc.Server
}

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

func (s *Server) Addr() string { return s.ln.Addr().String() }

func (s *Server) Serve() {
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}
		go s.rpc.ServeConn(conn)
	}
}

func (s *Server) Close() error { return s.ln.Close() }


type Transport struct {
	addrs       map[string]string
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

func (t *Transport) Close() {
	t.mu.Lock()
	defer t.mu.Unlock()
	for peer, c := range t.clients {
		c.Close()
		delete(t.clients, peer)
	}
}

func (t *Transport) call(ctx context.Context, peer, method string, args, reply any) error {
	client, err := t.client(peer)
	if err != nil {
		return err
	}

	call := client.Go(method, args, reply, make(chan *rpc.Call, 1))
	select {
	case <-call.Done:
		if call.Error != nil {
		
		
			t.drop(peer, client)
			return fmt.Errorf("netrpc: %s to %s: %w", method, peer, call.Error)
		}
		return nil
	case <-ctx.Done():
	
		return ctx.Err()
	}
}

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

var _ raft.Transport = (*Transport)(nil)
