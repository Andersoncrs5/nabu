package kv_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/Andersoncrs5/nabu/internal/kv"
	"github.com/Andersoncrs5/nabu/internal/raft"
	"github.com/Andersoncrs5/nabu/internal/raft/rafttest"
)

// Integração: 3 nós Raft reais (rede em memória), cada um com seu Store.
// Uma escrita no líder aparece no map de todos.
func TestKVOnRaftCluster(t *testing.T) {
	ids := []string{"n1", "n2", "n3"}
	net := rafttest.NewNetwork()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	stores := map[string]*kv.Store{}
	nodes := map[string]*raft.Node{}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	for _, id := range ids {
		var peers []string
		for _, p := range ids {
			if p != id {
				peers = append(peers, p)
			}
		}
		applyCh := make(chan raft.ApplyMsg)
		node, err := raft.NewNode(raft.Config{
			ID: id, Peers: peers, Transport: net.Transport(id),
			Storage: rafttest.NewMemoryStorage(), ApplyCh: applyCh, Logger: logger,
		})
		if err != nil {
			t.Fatal(err)
		}
		net.Register(id, node)
		store := kv.New(node, logger)
		go store.Run(ctx, applyCh)
		nodes[id], stores[id] = node, store
		node.Start()
		t.Cleanup(node.Stop)
	}

	// Escreve tentando cada nó até achar o líder (como um cliente faria).
	write := func(key, value string) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			for _, id := range ids {
				opCtx, opCancel := context.WithTimeout(ctx, time.Second)
				err := stores[id].Set(opCtx, key, value)
				opCancel()
				if err == nil {
					return
				}
				if !errors.Is(err, kv.ErrNotLeader) {
					t.Logf("Set via %s: %v (retrying)", id, err)
				}
			}
			time.Sleep(50 * time.Millisecond)
		}
		t.Fatalf("Set(%q) did not succeed within 5s", key)
	}

	for i := 0; i < 5; i++ {
		write(fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i))
	}

	// Leitura linearizável no líder.
	for _, id := range ids {
		if _, isLeader := nodes[id].State(); !isLeader {
			continue
		}
		v, found, err := stores[id].Get(ctx, "k4")
		if err != nil || !found || v != "v4" {
			t.Fatalf("Get k4 on leader = (%q, %v, %v), want (\"v4\", true, nil)", v, found, err)
		}
	}

	// Followers não respondem Get (não são líderes): ErrNotLeader.
	for _, id := range ids {
		if _, isLeader := nodes[id].State(); isLeader {
			continue
		}
		if _, _, err := stores[id].Get(ctx, "k4"); !errors.Is(err, kv.ErrNotLeader) {
			t.Errorf("Get on follower %s: err = %v, want ErrNotLeader", id, err)
		}
	}
}
