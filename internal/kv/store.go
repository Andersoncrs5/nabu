package kv

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/trace"

	"github.com/Andersoncrs5/nabu/internal/raft"
)

const scope = "github.com/Andersoncrs5/nabu/internal/kv"

// O tracer global delega para o provider que o main configurar; sem
// telemetria ele é noop e não custa nada.
var tracer = otel.Tracer(scope)

var commitBuckets = []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5}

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

	ops            metric.Int64Counter
	commitDuration metric.Float64Histogram

	mu      sync.Mutex
	data    map[string]string
	waiters map[uint64]chan result
}

func New(r Proposer, logger *slog.Logger) *Store {
	if logger == nil {
		logger = slog.Default()
	}
	meter := otel.Meter(scope)

	var ops metric.Int64Counter = noop.Int64Counter{}
	if c, err := meter.Int64Counter("nabu.kv.operations",
		metric.WithDescription("Operações de KV por tipo e resultado.")); err == nil {
		ops = c
	} else {
		otel.Handle(err)
	}

	var commitDur metric.Float64Histogram = noop.Float64Histogram{}
	if h, err := meter.Float64Histogram("nabu.kv.commit.duration",
		metric.WithUnit("s"),
		metric.WithDescription("Do Propose ao apply no líder: replicação + commit + apply."),
		metric.WithExplicitBucketBoundaries(commitBuckets...)); err == nil {
		commitDur = h
	} else {
		otel.Handle(err)
	}

	return &Store{
		raft:           r,
		logger:         logger,
		ops:            ops,
		commitDuration: commitDur,
		data:           make(map[string]string),
		waiters:        make(map[uint64]chan result),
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

func (s *Store) submit(ctx context.Context, cmd Command) (res result, err error) {
	ctx, span := tracer.Start(ctx, "kv."+string(cmd.Op), trace.WithAttributes(
		attribute.String("nabu.kv.op", string(cmd.Op)),
		attribute.String("nabu.kv.key", cmd.Key),
	))
	defer func() { s.finish(ctx, span, cmd.Op, err) }()

	data, err := json.Marshal(cmd)
	if err != nil {
		return result{}, fmt.Errorf("kv: encode command: %w", err)
	}

	ch := make(chan result, 1)

	// raft.propose: append no log + persist (fsync) no líder.
	_, proposeSpan := tracer.Start(ctx, "raft.propose")
	s.mu.Lock()
	index, term, err := s.raft.Propose(data)
	if err != nil {
		s.mu.Unlock()
		proposeSpan.End()
		return result{}, fmt.Errorf("kv: propose %s %q: %w", cmd.Op, cmd.Key, err)
	}
	if old, ok := s.waiters[index]; ok {
		old <- result{term: 0}
	}
	s.waiters[index] = ch
	s.mu.Unlock()

	raftAttrs := []attribute.KeyValue{
		attribute.Int64("nabu.raft.index", int64(index)),
		attribute.Int64("nabu.raft.term", int64(term)),
	}
	proposeSpan.SetAttributes(raftAttrs...)
	proposeSpan.End()
	span.SetAttributes(raftAttrs...)

	// raft.commit: replicação para a maioria + commit + apply na FSM.
	proposedAt := time.Now()
	_, commitSpan := tracer.Start(ctx, "raft.commit")
	defer commitSpan.End()

	select {
	case res := <-ch:
		s.commitDuration.Record(ctx, time.Since(proposedAt).Seconds(),
			metric.WithAttributes(attribute.String("op", string(cmd.Op))))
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

// finish registra o resultado na métrica e no span, e fecha o span.
func (s *Store) finish(ctx context.Context, span trace.Span, op Op, err error) {
	out := outcome(err)
	s.ops.Add(ctx, 1, metric.WithAttributes(
		attribute.String("op", string(op)),
		attribute.String("result", out),
	))
	span.SetAttributes(attribute.String("nabu.kv.result", out))
	switch out {
	case "ok", "not_leader":
		// not_leader é fluxo normal: o HTTP responde 307.
	default:
		span.RecordError(err)
		span.SetStatus(codes.Error, out)
	}
	span.End()
}

func outcome(err error) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, ErrNotLeader):
		return "not_leader"
	case errors.Is(err, ErrLeadershipLost):
		return "leadership_lost"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	default:
		return "error"
	}
}