package kv

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"

	"github.com/Andersoncrs5/nabu/internal/raft"
)

var (


	ErrNotLeader = raft.ErrNotLeader



	ErrLeadershipLost = errors.New("kv: leadership lost before commit")
)

type Proposer interface {
	Propose(cmd []byte) (index, term uint64, err error)
}

type Op string

const (
	OpSet    Op = "set"
	OpGet    Op = "get"
	OpDelete Op = "delete"
)

type Command struct {
	Op    Op     `json:"op"`
	Key   string `json:"key"`
	Value string `json:"value,omitempty"`
}

type result struct {
	term  uint64
	value string
	found bool
}

type Store struct {
	raft   Proposer
	logger *slog.Logger

	mu      sync.Mutex
	data    map[string]string
	waiters map[uint64]chan result
}

func New(r Proposer, logger *slog.Logger) *Store {
	if logger == nil {
		logger = slog.Default()
	}
	return &Store{
		raft:    r,
		logger:  logger,
		data:    make(map[string]string),
		waiters: make(map[uint64]chan result),
	}
}

func (s *Store) Run(ctx context.Context, applyCh <-chan raft.ApplyMsg) {
	for {
		select {
		case <-ctx.Done():
			return
		case msg := <-applyCh:
			s.apply(msg)
		}
	}
}

func (s *Store) apply(msg raft.ApplyMsg) {
	var cmd Command
	if err := json.Unmarshal(msg.Command, &cmd); err != nil {
	
	
		s.logger.Error("invalid command in log", "index", msg.Index, "err", err)
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	res := result{term: msg.Term}
	switch cmd.Op {
	case OpSet:
		s.data[cmd.Key] = cmd.Value
	case OpDelete:
		delete(s.data, cmd.Key)
	case OpGet:
	
	
	
		res.value, res.found = s.data[cmd.Key]
	default:
		s.logger.Error("unknown op in log", "index", msg.Index, "op", cmd.Op)
	}

	if ch, ok := s.waiters[msg.Index]; ok {
		ch <- res
		delete(s.waiters, msg.Index)
	}
}

func (s *Store) Set(ctx context.Context, key, value string) error {
	_, err := s.submit(ctx, Command{Op: OpSet, Key: key, Value: value})
	return err
}

func (s *Store) Delete(ctx context.Context, key string) error {
	_, err := s.submit(ctx, Command{Op: OpDelete, Key: key})
	return err
}

func (s *Store) Get(ctx context.Context, key string) (value string, found bool, err error) {
	res, err := s.submit(ctx, Command{Op: OpGet, Key: key})
	if err != nil {
		return "", false, err
	}
	return res.value, res.found, nil
}

func (s *Store) submit(ctx context.Context, cmd Command) (result, error) {
	data, err := json.Marshal(cmd)
	if err != nil {
		return result{}, fmt.Errorf("kv: encode command: %w", err)
	}

	ch := make(chan result, 1)




	s.mu.Lock()
	index, term, err := s.raft.Propose(data)
	if err != nil {
		s.mu.Unlock()
		return result{}, fmt.Errorf("kv: propose %s %q: %w", cmd.Op, cmd.Key, err)
	}
	if old, ok := s.waiters[index]; ok {
	
	
	
		old <- result{term: 0}
	}
	s.waiters[index] = ch
	s.mu.Unlock()

	select {
	case res := <-ch:
		if res.term != term {
			return result{}, ErrLeadershipLost
		}
		return res, nil
	case <-ctx.Done():
		s.mu.Lock()
		if s.waiters[index] == ch {
			delete(s.waiters, index)
		}
		s.mu.Unlock()
		return result{}, fmt.Errorf("kv: waiting for index %d: %w", index, ctx.Err())
	}
}
