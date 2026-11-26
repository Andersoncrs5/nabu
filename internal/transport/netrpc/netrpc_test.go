package netrpc

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/Andersoncrs5/nabu/internal/raft"
	"github.com/Andersoncrs5/nabu/internal/raft/rafttest"
)

// lazyHandler permite abrir o listener (e descobrir a porta) antes de o
// Node existir; o Node é ligado depois.
type lazyHandler struct {
	mu sync.Mutex
	h  Handler
}

func (l *lazyHandler) set(h Handler) { l.mu.Lock(); l.h = h; l.mu.Unlock() }
func (l *lazyHandler) get() Handler  { l.mu.Lock(); defer l.mu.Unlock(); return l.h }

func (l *lazyHandler) HandleRequestVote(a *raft.RequestVoteArgs) *raft.RequestVoteReply {
	return l.get().HandleRequestVote(a)
}
func (l *lazyHandler) HandleAppendEntries(a *raft.AppendEntriesArgs) *raft.AppendEntriesReply {
	return l.get().HandleAppendEntries(a)
}

// Três nós Raft conversando por TCP de verdade: elegem líder e replicam.
func TestRaftOverTCP(t *testing.T) {
	ids := []string{"n1", "n2", "n3"}
	addrs := map[string]string{}
	lazies := map[string]*lazyHandler{}

	for _, id := range ids {
		lazies[id] = &lazyHandler{}
		srv, err := Listen("127.0.0.1:0", lazies[id])
		if err != nil {
			t.Fatal(err)
		}
		addrs[id] = srv.Addr()
		go srv.Serve()
		t.Cleanup(func() { srv.Close() })
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	applyChs := map[string]chan raft.ApplyMsg{}
	nodes := map[string]*raft.Node{}
	for _, id := range ids {
		peers := map[string]string{}
		var peerIDs []string
		for _, p := range ids {
			if p != id {
				peers[p] = addrs[p]
				peerIDs = append(peerIDs, p)
			}
		}
		tr := NewTransport(peers)
		t.Cleanup(tr.Close)

		applyChs[id] = make(chan raft.ApplyMsg, 16)
		node, err := raft.NewNode(raft.Config{
			ID: id, Peers: peerIDs, Transport: tr,
			Storage: rafttest.NewMemoryStorage(), ApplyCh: applyChs[id], Logger: logger,
		})
		if err != nil {
			t.Fatal(err)
		}
		lazies[id].set(node)
		nodes[id] = node
	}
	for _, id := range ids {
		nodes[id].Start()
		t.Cleanup(nodes[id].Stop)
	}

	// Propor no líder (esperando a eleição).
	var index uint64
	deadline := time.Now().Add(3 * time.Second)
	for index == 0 && time.Now().Before(deadline) {
		for _, id := range ids {
			if i, _, err := nodes[id].Propose([]byte("hello")); err == nil {
				index = i
				break
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	if index == 0 {
		t.Fatal("no leader accepted Propose within 3s")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for _, id := range ids {
		select {
		case msg := <-applyChs[id]:
			if msg.Index != index || string(msg.Command) != "hello" {
				t.Errorf("%s applied %+v, want index %d \"hello\"", id, msg, index)
			}
		case <-ctx.Done():
			t.Fatalf("%s did not apply within 3s", id)
		}
	}
}
