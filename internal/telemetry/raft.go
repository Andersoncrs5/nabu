package telemetry

import (
	"context"
	"errors"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/Andersoncrs5/nabu/internal/raft"
)

const raftScope = "github.com/Andersoncrs5/nabu/internal/raft"

var (

	rpcBuckets = []float64{0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25}

	persistBuckets = []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1}
)

type RaftMetrics struct {
	meter       metric.Meter
	elections   metric.Int64Counter
	transitions metric.Int64Counter
	rpcDuration metric.Float64Histogram
	entries     metric.Int64Counter
	persist     metric.Float64Histogram
}

var _ raft.Metrics = (*RaftMetrics)(nil)

func NewRaftMetrics(mp metric.MeterProvider) (*RaftMetrics, error) {
	m := &RaftMetrics{meter: mp.Meter(raftScope)}

	var errs []error
	check := func(err error) {
		if err != nil {
			errs = append(errs, err)
		}
	}
	var err error

	m.elections, err = m.meter.Int64Counter("nabu.raft.elections",
		metric.WithDescription("Eleições iniciadas por este nó."))
	check(err)
	m.transitions, err = m.meter.Int64Counter("nabu.raft.role.transitions",
		metric.WithDescription("Transições de papel (follower, candidate, leader)."))
	check(err)
	m.rpcDuration, err = m.meter.Float64Histogram("nabu.raft.rpc.duration",
		metric.WithUnit("s"),
		metric.WithDescription("Latência dos RPCs enviados, por tipo, peer e resultado."),
		metric.WithExplicitBucketBoundaries(rpcBuckets...))
	check(err)
	m.entries, err = m.meter.Int64Counter("nabu.raft.entries.replicated",
		metric.WithDescription("Entradas aceitas pelos followers (inclui reenvios)."))
	check(err)
	m.persist, err = m.meter.Float64Histogram("nabu.raft.persist.duration",
		metric.WithUnit("s"),
		metric.WithDescription("Duração do Storage.Save (encode + write + fsync + rename)."),
		metric.WithExplicitBucketBoundaries(persistBuckets...))
	check(err)

	return m, errors.Join(errs...)
}

var bg = context.Background()

func (m *RaftMetrics) ElectionStarted(uint64) { m.elections.Add(bg, 1) }

func (m *RaftMetrics) RoleChanged(from, to raft.Role) {
	m.transitions.Add(bg, 1, metric.WithAttributes(
		attribute.String("from", from.String()),
		attribute.String("to", to.String()),
	))
}

func (m *RaftMetrics) RequestVoteSent(peer string, d time.Duration, res raft.RPCResult) {
	m.rpcDuration.Record(bg, d.Seconds(), metric.WithAttributes(
		attribute.String("rpc", "request_vote"),
		attribute.String("peer", peer),
		attribute.String("result", string(res)),
		attribute.Bool("heartbeat", false),
	))
}

func (m *RaftMetrics) AppendEntriesSent(peer string, entries int, d time.Duration, res raft.RPCResult) {
	m.rpcDuration.Record(bg, d.Seconds(), metric.WithAttributes(
		attribute.String("rpc", "append_entries"),
		attribute.String("peer", peer),
		attribute.String("result", string(res)),
		attribute.Bool("heartbeat", entries == 0),
	))
	if entries > 0 && res == raft.RPCOK {
		m.entries.Add(bg, int64(entries), metric.WithAttributes(attribute.String("peer", peer)))
	}
}

func (m *RaftMetrics) Persisted(d time.Duration) { m.persist.Record(bg, d.Seconds()) }

type StatsSource interface{ Stats() raft.Stats }
type SizeSource interface{ Size() int64 }

func (m *RaftMetrics) Observe(node StatsSource, storage SizeSource) error {
	var errs []error
	gauge := func(name, desc, unit string) metric.Int64ObservableGauge {
		g, err := m.meter.Int64ObservableGauge(name,
			metric.WithDescription(desc), metric.WithUnit(unit))
		if err != nil {
			errs = append(errs, err)
		}
		return g
	}

	term := gauge("nabu.raft.term", "Termo atual.", "")
	role := gauge("nabu.raft.role", "Papel: 0=follower, 1=candidate, 2=leader.", "")
	lastIndex := gauge("nabu.raft.log.last_index", "Índice da última entrada do log.", "")
	commit := gauge("nabu.raft.commit_index", "Maior índice sabidamente commitado.", "")
	applied := gauge("nabu.raft.last_applied", "Maior índice entregue à FSM.", "")
	lag := gauge("nabu.raft.replication.lag", "Entradas que o peer ainda não tem (só no líder).", "")
	size := gauge("nabu.storage.state.size", "Tamanho do estado persistido.", "By")
	if err := errors.Join(errs...); err != nil {
		return err
	}

	_, err := m.meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		s := node.Stats()
		o.ObserveInt64(term, int64(s.Term))
		o.ObserveInt64(role, int64(s.Role))
		o.ObserveInt64(lastIndex, int64(s.LastLogIndex))
		o.ObserveInt64(commit, int64(s.CommitIndex))
		o.ObserveInt64(applied, int64(s.LastApplied))
		for peer, match := range s.MatchIndex {
			o.ObserveInt64(lag, int64(s.LastLogIndex-match),
				metric.WithAttributes(attribute.String("peer", peer)))
		}
		if storage != nil {
			o.ObserveInt64(size, storage.Size())
		}
		return nil
	}, term, role, lastIndex, commit, applied, lag, size)
	return err
}