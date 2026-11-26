package rafttest

import (
	"fmt"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/Andersoncrs5/nabu/internal/raft"
)

type Cluster struct {
	t     testing.TB
	Net   *Network
	IDs   []string
	Nodes map[string]*raft.Node
}

func NewCluster(t testing.TB, size int) *Cluster {
	t.Helper()

	c := &Cluster{t: t, Net: NewNetwork(), Nodes: make(map[string]*raft.Node, size)}
	for i := 1; i <= size; i++ {
		c.IDs = append(c.IDs, fmt.Sprintf("n%d", i))
	}

	var handler slog.Handler = slog.NewTextHandler(io.Discard, nil)
	if os.Getenv("NABU_TEST_LOG") != "" {
		handler = slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug})
	}
	logger := slog.New(handler)

	for _, id := range c.IDs {
		node, err := raft.NewNode(raft.Config{
			ID:        id,
			Peers:     others(c.IDs, id),
			Transport: c.Net.Transport(id),
			Logger:    logger,
		})
		if err != nil {
			t.Fatalf("NewNode(%s): %v", id, err)
		}
		c.Nodes[id] = node
		c.Net.Register(id, node)
	}

	for _, id := range c.IDs {
		c.Nodes[id].Start()
	}
	t.Cleanup(func() {
		for _, n := range c.Nodes {
			n.Stop()
		}
	})
	return c
}

func others(ids []string, self string) []string {
	out := make([]string, 0, len(ids)-1)
	for _, id := range ids {
		if id != self {
			out = append(out, id)
		}
	}
	return out
}

func (c *Cluster) CheckOneLeader() string {
	c.t.Helper()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		time.Sleep(100 * time.Millisecond)

		leaders := make(map[uint64][]string)
		for _, id := range c.IDs {
			if !c.Net.IsConnected(id) {
				continue
			}
			if term, isLeader := c.Nodes[id].State(); isLeader {
				leaders[term] = append(leaders[term], id)
			}
		}

		var lastTerm uint64
		for term, ids := range leaders {
			if len(ids) > 1 {
				c.t.Fatalf("term %d has %d leaders: %v", term, len(ids), ids)
			}
			if term > lastTerm {
				lastTerm = term
			}
		}
		if len(leaders) > 0 {
			return leaders[lastTerm][0]
		}
	}

	c.t.Fatalf("no leader elected within 2s")
	return ""
}

func (c *Cluster) CheckNoLeader() {
	c.t.Helper()
	for _, id := range c.IDs {
		if !c.Net.IsConnected(id) {
			continue
		}
		if _, isLeader := c.Nodes[id].State(); isLeader {
			c.t.Fatalf("expected no leader among connected nodes, but %s is leader", id)
		}
	}
}