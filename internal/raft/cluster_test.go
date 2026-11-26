package raft_test

import (
	"testing"
	"time"

	"github.com/Andersoncrs5/nabu/internal/raft/rafttest"
)

const settle = 1 * time.Second

func TestInitialElection(t *testing.T) {
	c := rafttest.NewCluster(t, 3)

	leader := c.CheckOneLeader()
	term1, _ := c.Nodes[leader].State()

	time.Sleep(settle)

	term2, _ := c.Nodes[leader].State()
	if term2 != term1 {
		t.Errorf("term changed with no failures: %d -> %d (heartbeats not holding leadership?)", term1, term2)
	}
	if got := c.CheckOneLeader(); got != leader {
		t.Errorf("leader changed with no failures: %s -> %s", leader, got)
	}
}

func TestReElection(t *testing.T) {
	c := rafttest.NewCluster(t, 3)

	old := c.CheckOneLeader()
	oldTerm, _ := c.Nodes[old].State()

	c.Net.Disconnect(old)
	newLeader := c.CheckOneLeader()
	if newLeader == old {
		t.Fatalf("disconnected leader %s is still the leader", old)
	}
	if newTerm, _ := c.Nodes[newLeader].State(); newTerm <= oldTerm {
		t.Errorf("new leader term %d, want > %d", newTerm, oldTerm)
	}

	c.Net.Reconnect(old)
	time.Sleep(settle)

	leaders := 0
	for _, id := range c.IDs {
		if _, isLeader := c.Nodes[id].State(); isLeader {
			leaders++
		}
	}
	if leaders != 1 {
		t.Errorf("after reconnecting old leader: %d leaders, want 1", leaders)
	}
}

func TestNoQuorumNoLeader(t *testing.T) {
	c := rafttest.NewCluster(t, 3)

	leader := c.CheckOneLeader()
	var follower string
	for _, id := range c.IDs {
		if id != leader {
			follower = id
			break
		}
	}

	c.Net.Disconnect(leader)
	c.Net.Disconnect(follower)
	time.Sleep(settle)
	c.CheckNoLeader()

	c.Net.Reconnect(follower)
	c.CheckOneLeader()
}