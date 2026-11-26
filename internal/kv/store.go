// Package kv é a máquina de estados (FSM) do Nabu: um map[string]string
// alterado somente pelos comandos que o Raft commita e entrega no applyCh.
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
	// ErrNotLeader: o comando não foi proposto; reenviar ao líder é seguro.
	// É o mesmo valor do raft, para errors.Is funcionar dos dois lados.
	ErrNotLeader = raft.ErrNotLeader

	// ErrLeadershipLost: o comando foi proposto, mas outra entrada ocupou o
	// índice dele (o líder caiu antes do commit). Ele NÃO foi aplicado.
	ErrLeadershipLost = errors.New("kv: leadership lost before commit")
)

// Proposer é o que o kv precisa do raft. Definida aqui (quem consome
// define a interface): *raft.Node satisfaz, e os testes podem trocar.
type Proposer interface {
	Propose(cmd []byte) (index, term uint64, err error)
}

// Op é o tipo de operação de um comando.
type Op string

const (
	OpSet    Op = "set"
	OpGet    Op = "get"
	OpDelete Op = "delete"
)

// Command é o que vai, serializado em JSON, dentro de raft.LogEntry.Command.
// JSON em vez de gob/protobuf: legível nos logs e no arquivo de estado;
// eficiência fica para o v2 (protobuf).
type Command struct {
	Op    Op     `json:"op"`
	Key   string `json:"key"`
	Value string `json:"value,omitempty"`
}

// result é o efeito de aplicar um comando, devolvido a quem o propôs.
type result struct {
	term  uint64 // termo da entrada aplicada no índice
	value string
	found bool
}

// Store aplica os comandos commitados num map e acorda quem os propôs.
//
// Ordem de locks: Store.mu -> lock interno do raft (em Propose). O raft
// nunca chama o kv segurando o próprio lock (o applyCh é enviado sem
// lock), então essa ordem não forma ciclo.
type Store struct {
	raft   Proposer
	logger *slog.Logger

	mu      sync.Mutex
	data    map[string]string
	waiters map[uint64]chan result // índice -> quem espera esse índice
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

// Run consome o applyCh até ctx ser cancelado. É a ÚNICA goroutine que
// altera o map: todos os nós aplicam os mesmos comandos na mesma ordem,
// então todos chegam ao mesmo map (State Machine Safety, §5.4.3).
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
		// Comando inválido commitado: todos os nós o ignoram igualmente,
		// então os maps continuam iguais. Só logamos.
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
		// Get passa pelo log: só é respondido depois que todas as escritas
		// anteriores foram aplicadas (leitura linearizável, mas cara).
		// ReadIndex no v3 evita gravar leituras no log.
		res.value, res.found = s.data[cmd.Key]
	default:
		s.logger.Error("unknown op in log", "index", msg.Index, "op", cmd.Op)
	}

	if ch, ok := s.waiters[msg.Index]; ok {
		ch <- res // buffer 1: nunca bloqueia
		delete(s.waiters, msg.Index)
	}
}

// Set grava key = value e retorna depois que o comando foi aplicado.
func (s *Store) Set(ctx context.Context, key, value string) error {
	_, err := s.submit(ctx, Command{Op: OpSet, Key: key, Value: value})
	return err
}

// Delete remove key e retorna depois que o comando foi aplicado.
func (s *Store) Delete(ctx context.Context, key string) error {
	_, err := s.submit(ctx, Command{Op: OpDelete, Key: key})
	return err
}

// Get lê key passando pelo log (linearizável).
func (s *Store) Get(ctx context.Context, key string) (value string, found bool, err error) {
	res, err := s.submit(ctx, Command{Op: OpGet, Key: key})
	if err != nil {
		return "", false, err
	}
	return res.value, res.found, nil
}

// submit propõe o comando e espera ele ser aplicado.
//
// Três desfechos:
//   - aplicado no índice e termo propostos: sucesso;
//   - aplicado outro comando naquele índice (termo diferente): ErrLeadershipLost;
//   - ctx expira antes: resultado DESCONHECIDO (pode ter sido aplicado ou não).
//
// v1 não deduplica retries: Set e Delete são idempotentes, então repetir
// é inofensivo no caso comum. Dedup por sessão é o v2.
func (s *Store) submit(ctx context.Context, cmd Command) (result, error) {
	data, err := json.Marshal(cmd)
	if err != nil {
		return result{}, fmt.Errorf("kv: encode command: %w", err)
	}

	ch := make(chan result, 1)

	// Propose e o registro do waiter sob o MESMO lock: sem isso, num
	// cluster rápido o comando poderia ser aplicado entre o Propose e o
	// registro, e ninguém acordaria quem espera.
	s.mu.Lock()
	index, term, err := s.raft.Propose(data)
	if err != nil {
		s.mu.Unlock()
		return result{}, fmt.Errorf("kv: propose %s %q: %w", cmd.Op, cmd.Key, err)
	}
	if old, ok := s.waiters[index]; ok {
		// Alguém esperava este índice de um mandato anterior: a entrada
		// dele foi sobrescrita. Termo 0 nunca bate: ele recebe
		// ErrLeadershipLost em vez de esperar até o timeout.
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
