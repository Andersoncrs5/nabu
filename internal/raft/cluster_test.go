package raft_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/Andersoncrs5/nabu/internal/raft"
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
	follower := otherThan(c, leader)

	c.Net.Disconnect(leader)
	c.Net.Disconnect(follower)
	time.Sleep(settle)
	c.CheckNoLeader()

	c.Net.Reconnect(follower)
	c.CheckOneLeader()
}


func TestBasicAgree(t *testing.T) {
	c := rafttest.NewCluster(t, 3)
	c.CheckOneLeader()

	for i := 1; i <= 3; i++ {
		if got := c.One(cmd(i), 3); got != uint64(i) {
			t.Fatalf("command %d committed at index %d, want %d", i, got, i)
		}
	}
}

func TestFollowerRejoin(t *testing.T) {
	c := rafttest.NewCluster(t, 3)
	leader := c.CheckOneLeader()
	c.One(cmd(1), 3)

	follower := otherThan(c, leader)
	c.Net.Disconnect(follower)


	c.One(cmd(2), 2)
	c.One(cmd(3), 2)

	c.Net.Reconnect(follower)
	idx := c.One(cmd(4), 3)
	for i := uint64(1); i <= idx; i++ {
		if n, _ := c.NCommitted(i); n != 3 {
			t.Errorf("index %d applied on %d nodes, want 3", i, n)
		}
	}
}

func TestNoCommitWithoutQuorum(t *testing.T) {
	c := rafttest.NewCluster(t, 3)
	leader := c.CheckOneLeader()
	c.One(cmd(1), 3)

	for _, id := range c.IDs {
		if id != leader {
			c.Net.Disconnect(id)
		}
	}

	index, _, err := c.Nodes[leader].Propose(cmd(2))
	if err != nil {
		t.Fatalf("Propose on leader: %v", err)
	}
	time.Sleep(settle)
	if n, _ := c.NCommitted(index); n != 0 {
		t.Fatalf("index %d applied on %d nodes without quorum, want 0", index, n)
	}

	for _, id := range c.IDs {
		c.Net.Reconnect(id)
	}
	c.One(cmd(3), 3)
}

func TestDivergentLeaderRejoins(t *testing.T) {
	c := rafttest.NewCluster(t, 3)
	c.One(cmd(1), 3)

	old := c.CheckOneLeader()
	c.Net.Disconnect(old)


	for i := 0; i < 3; i++ {
		if _, _, err := c.Nodes[old].Propose([]byte(fmt.Sprintf("lost-%d", i))); err != nil {
			t.Fatalf("Propose on isolated old leader: %v", err)
		}
	}


	c.One(cmd(2), 2)
	c.One(cmd(3), 2)

	c.Net.Reconnect(old)
	idx := c.One(cmd(4), 3)

	for i := uint64(1); i <= idx; i++ {
		n, got := c.NCommitted(i)
		if n != 3 {
			t.Errorf("index %d applied on %d nodes, want 3", i, n)
		}
		if len(got) >= 4 && string(got[:4]) == "lost" {
			t.Errorf("index %d applied uncommitted entry %q from isolated leader", i, got)
		}
	}
}


func TestPersistRestartAll(t *testing.T) {
	c := rafttest.NewCluster(t, 3)
	first := c.One(cmd(1), 3)

	for _, id := range c.IDs {
		c.Crash(id)
	}
	for _, id := range c.IDs {
		c.Restart(id)
	}

	second := c.One(cmd(2), 3)
	if second <= first {
		t.Errorf("new command at index %d, want > %d (log lost on restart?)", second, first)
	}

	if n, got := c.NCommitted(first); n != 3 || string(got) != string(cmd(1)) {
		t.Errorf("index %d after restart: applied on %d nodes with %q, want 3 with %q", first, n, got, cmd(1))
	}
}

func TestPersistLeaderCrash(t *testing.T) {
	c := rafttest.NewCluster(t, 3)
	c.One(cmd(1), 3)

	leader := c.CheckOneLeader()
	c.Crash(leader)
	c.One(cmd(2), 2)

	c.Restart(leader)
	c.One(cmd(3), 3)
}

func TestPersistVoteSurvivesRestart(t *testing.T) {
	storage := rafttest.NewMemoryStorage()
	newNode := func() *raft.Node {
		n, err := raft.NewNode(raft.Config{
			ID:        "n1",
			Peers:     []string{"n2", "n3"},
			Transport: rafttest.NewNetwork().Transport("n1"),
			Storage:   storage,
			ApplyCh:   make(chan raft.ApplyMsg),
		})
		if err != nil {
			t.Fatalf("NewNode: %v", err)
		}
		return n
	}

	n := newNode()
	if r := n.HandleRequestVote(&raft.RequestVoteArgs{Term: 5, CandidateID: "n2"}); !r.VoteGranted {
		t.Fatalf("first vote in term 5 not granted")
	}


	n = newNode()
	if term, _ := n.State(); term != 5 {
		t.Errorf("restored term = %d, want 5", term)
	}
	if r := n.HandleRequestVote(&raft.RequestVoteArgs{Term: 5, CandidateID: "n3"}); r.VoteGranted {
		t.Errorf("voted for n3 in term 5 after restart, but already voted for n2 (votedFor not persisted)")
	}
	if r := n.HandleRequestVote(&raft.RequestVoteArgs{Term: 5, CandidateID: "n2"}); !r.VoteGranted {
		t.Errorf("retry from n2 in term 5 after restart should be granted")
	}
}


func cmd(i int) []byte { return []byte(fmt.Sprintf("cmd-%d", i)) }

func otherThan(c *rafttest.Cluster, id string) string {
	for _, other := range c.IDs {
		if other != id {
			return other
		}
	}
	return ""
}
