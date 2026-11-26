package raft

import (
	"context"
	"errors"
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

	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	RPCTimeout         time.Duration
	HeartbeatInterval time.Duration
}

type Node struct {
	id                 string
	peers              []string
	transport          Transport
	storage            Storage
	applyCh            chan<- ApplyMsg
	logger             *slog.Logger

	heartbeatInterval time.Duration
	electionTimeoutMin time.Duration
	electionTimeoutMax time.Duration
	rpcTimeout         time.Duration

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
	if cfg.ElectionTimeoutMin == 0 {
		cfg.ElectionTimeoutMin = 150 * time.Millisecond
	}
	if cfg.ElectionTimeoutMax == 0 {
		cfg.ElectionTimeoutMax = 300 * time.Millisecond
	}
	if cfg.ElectionTimeoutMax <= cfg.ElectionTimeoutMin {
		return nil, errors.New("raft: ElectionTimeoutMax must be > ElectionTimeoutMin")
	}
	if cfg.RPCTimeout == 0 {
		cfg.RPCTimeout = 100 * time.Millisecond
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.HeartbeatInterval == 0 {
		cfg.HeartbeatInterval = 50 * time.Millisecond
	}

	return &Node{
		id:                 cfg.ID,
		peers:              cfg.Peers,
		transport:          cfg.Transport,
		storage:            cfg.Storage,
		applyCh:            cfg.ApplyCh,
		logger:             cfg.Logger.With("node_id", cfg.ID),
		electionTimeoutMin: cfg.ElectionTimeoutMin,
		electionTimeoutMax: cfg.ElectionTimeoutMax,
		heartbeatInterval:  cfg.HeartbeatInterval,
		rpcTimeout:         cfg.RPCTimeout,
		log:                []LogEntry{{}},
		role:               Follower,
	}, nil
}

func (n *Node) Start() {
	ctx, cancel := context.WithCancel(context.Background())

	n.mu.Lock()
	n.cancel = cancel
	n.resetElectionTimer()
	n.mu.Unlock()

	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		n.ticker(ctx)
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
	
	index = n.lastLogIndex()
	n.logger.Debug("command proposed", "term", n.currentTerm, "index", index)
	return index, n.currentTerm, nil
}

func (n *Node) LeaderID() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.leaderID
}