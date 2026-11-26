package raft

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

var ErrNotLeader = errors.New("raft: not leader")

type Config struct {
	ID        string
	Peers     []string
	Transport Transport
	Storage   Storage
	ApplyCh   chan<- ApplyMsg
	Logger    *slog.Logger
	Metrics   Metrics

	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	HeartbeatInterval  time.Duration
	RPCTimeout         time.Duration
}

type Node struct {
	id                 string
	peers              []string
	transport          Transport
	storage            Storage
	applyCh            chan<- ApplyMsg
	logger             *slog.Logger
	metrics            Metrics
	electionTimeoutMin time.Duration
	electionTimeoutMax time.Duration
	heartbeatInterval  time.Duration
	rpcTimeout         time.Duration

	applyNotify  chan struct{}
	replicateNow chan struct{}

	wg sync.WaitGroup

	mu sync.Mutex

	currentTerm uint64
	votedFor    string
	log         []LogEntry

	commitIndex uint64
	lastApplied uint64

	nextIndex  map[string]uint64
	matchIndex map[string]uint64

	role             Role
	leaderID         string
	electionDeadline time.Time
	cancel           context.CancelFunc
}

func NewNode(cfg Config) (*Node, error) {
	if cfg.ID == "" {
		return nil, errors.New("raft: Config.ID is required")
	}
	if cfg.Transport == nil {
		return nil, errors.New("raft: Config.Transport is required")
	}
	if cfg.Storage == nil {
		return nil, errors.New("raft: Config.Storage is required")
	}
	if cfg.ApplyCh == nil {
		return nil, errors.New("raft: Config.ApplyCh is required")
	}
	if cfg.ElectionTimeoutMin == 0 {
		cfg.ElectionTimeoutMin = 150 * time.Millisecond
	}
	if cfg.ElectionTimeoutMax == 0 {
		cfg.ElectionTimeoutMax = 300 * time.Millisecond
	}
	if cfg.ElectionTimeoutMax <= cfg.ElectionTimeoutMin {
		return nil, errors.New("raft: ElectionTimeoutMax must be > ElectionTimeoutMin")
	}
	if cfg.HeartbeatInterval == 0 {
		cfg.HeartbeatInterval = 50 * time.Millisecond
	}
	if cfg.RPCTimeout == 0 {
		cfg.RPCTimeout = 100 * time.Millisecond
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Metrics == nil {
		cfg.Metrics = noopMetrics{}
	}

	st, err := cfg.Storage.Load()
	if err != nil {
		return nil, fmt.Errorf("raft: load persisted state: %w", err)
	}
	log := st.Log
	if len(log) == 0 {
		log = []LogEntry{{}}
	}

	n := &Node{
		id:                 cfg.ID,
		peers:              cfg.Peers,
		transport:          cfg.Transport,
		storage:            cfg.Storage,
		applyCh:            cfg.ApplyCh,
		logger:             cfg.Logger.With("node_id", cfg.ID),
		metrics:            cfg.Metrics,
		electionTimeoutMin: cfg.ElectionTimeoutMin,
		electionTimeoutMax: cfg.ElectionTimeoutMax,
		heartbeatInterval:  cfg.HeartbeatInterval,
		rpcTimeout:         cfg.RPCTimeout,
		applyNotify:        make(chan struct{}, 1),
		replicateNow:       make(chan struct{}, 1),
		currentTerm:        st.CurrentTerm,
		votedFor:           st.VotedFor,
		log:                log,
		role:               Follower,
	}
	n.logger.Info("node restored",
		"term", n.currentTerm, "voted_for", n.votedFor, "last_index", n.lastLogIndex())
	return n, nil
}

func (n *Node) Start() {
	ctx, cancel := context.WithCancel(context.Background())

	n.mu.Lock()
	n.cancel = cancel
	n.resetElectionTimer()
	n.mu.Unlock()

	n.wg.Add(2)
	go func() {
		defer n.wg.Done()
		n.ticker(ctx)
	}()
	go func() {
		defer n.wg.Done()
		n.applier(ctx)
	}()
}

func (n *Node) Stop() {
	n.mu.Lock()
	cancel := n.cancel
	n.cancel = nil
	n.mu.Unlock()

	if cancel == nil {
		return
	}
	cancel()
	n.wg.Wait()
}

func (n *Node) State() (term uint64, isLeader bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.currentTerm, n.role == Leader
}

func (n *Node) LeaderID() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.leaderID
}

func (n *Node) Propose(cmd []byte) (index, term uint64, err error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.role != Leader {
		return 0, 0, ErrNotLeader
	}

	n.log = append(n.log, LogEntry{
		Term:    n.currentTerm,
		Command: append([]byte(nil), cmd...),
	})
	n.persist()

	index = n.lastLogIndex()
	n.logger.Debug("command proposed", "term", n.currentTerm, "index", index)

	n.advanceCommitIndex()
	notify(n.replicateNow)
	return index, n.currentTerm, nil
}

func notify(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func (n *Node) applier(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-n.applyNotify:
		}

		for {
			n.mu.Lock()
			if n.lastApplied >= n.commitIndex {
				n.mu.Unlock()
				break
			}
			n.lastApplied++
			e := n.log[n.lastApplied]
			msg := ApplyMsg{Index: n.lastApplied, Term: e.Term, Command: e.Command}
			n.mu.Unlock()

			select {
			case n.applyCh <- msg:
			case <-ctx.Done():
				return
			}
		}
	}
}