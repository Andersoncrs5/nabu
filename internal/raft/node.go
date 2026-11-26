package raft

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

// ErrNotLeader: este nó não é líder; a proposta NÃO foi aceita e pode
// ser reenviada ao líder com segurança (ver LeaderID para o redirect).
var ErrNotLeader = errors.New("raft: not leader")

// Config reúne as dependências e parâmetros de um Node.
// Montada pelo cmd/ (composition root) ou pelos testes.
type Config struct {
	ID        string
	Peers     []string // IDs dos OUTROS nós
	Transport Transport
	Storage   Storage
	ApplyCh   chan<- ApplyMsg
	Logger    *slog.Logger

	ElectionTimeoutMin time.Duration // padrão 150ms
	ElectionTimeoutMax time.Duration // padrão 300ms
	HeartbeatInterval  time.Duration // padrão 50ms; bem menor que ElectionTimeoutMin
	RPCTimeout         time.Duration // padrão 100ms
}

// Node é um servidor Raft.
//
// Concorrência:
//   - Campos do bloco "imutáveis" são definidos em NewNode e nunca mudam;
//     podem ser lidos sem lock.
//   - mu protege TODOS os demais campos (exceto wg, que se sincroniza sozinho).
//   - Nunca segurar mu durante RPC nem durante envio no applyCh.
//   - persist() roda sob mu (ver storage.go).
type Node struct {
	// --- Imutáveis após NewNode (sem lock) ---
	id                 string
	peers              []string
	transport          Transport
	storage            Storage
	applyCh            chan<- ApplyMsg
	logger             *slog.Logger
	electionTimeoutMin time.Duration
	electionTimeoutMax time.Duration
	heartbeatInterval  time.Duration
	rpcTimeout         time.Duration

	// Sinais (canais com buffer 1, envio não bloqueante; ver notify).
	applyNotify  chan struct{} // commitIndex avançou: acordar o aplicador
	replicateNow chan struct{} // Propose: replicar já, sem esperar o heartbeat

	wg sync.WaitGroup // goroutines vivas; Stop espera todas

	mu sync.Mutex

	// --- Persistente (Figure 2) (mu) ---
	// Gravado com persist() ANTES de responder qualquer RPC que o altere.
	currentTerm uint64     // último termo visto; só cresce
	votedFor    string     // "" = não votou em currentTerm
	log         []LogEntry // log[0] = sentinela {Term: 0}; len(log) >= 1

	// --- Volátil em todos (Figure 2) (mu) ---
	// Invariante: lastApplied <= commitIndex <= lastLogIndex().
	commitIndex uint64 // maior índice sabidamente commitado; nunca diminui
	lastApplied uint64 // maior índice já entregue no applyCh

	// --- Volátil do líder (Figure 2) (mu) ---
	// Reinicializados a cada eleição vencida; sem significado fora de Leader.
	nextIndex  map[string]uint64 // próximo índice a enviar (otimista)
	matchIndex map[string]uint64 // maior índice confirmado (pessimista)

	// --- Prática (mu) ---
	role             Role
	leaderID         string             // líder do currentTerm; "" se desconhecido
	electionDeadline time.Time          // passou disso sem ser líder: eleição
	cancel           context.CancelFunc // encerra as goroutines; nil = parado
}

// NewNode valida a Config, restaura o estado persistido e cria um nó
// parado, como Follower.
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

	st, err := cfg.Storage.Load()
	if err != nil {
		return nil, fmt.Errorf("raft: load persisted state: %w", err)
	}
	log := st.Log
	if len(log) == 0 {
		log = []LogEntry{{}} // primeira execução: só o sentinela
	}

	n := &Node{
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
		applyNotify:        make(chan struct{}, 1),
		replicateNow:       make(chan struct{}, 1),
		currentTerm:        st.CurrentTerm,
		votedFor:           st.VotedFor,
		log:                log,
		role:               Follower,
		// commitIndex e lastApplied voltam a 0: são voláteis. O líder
		// ensina o commitIndex de novo no primeiro AppendEntries, e o
		// aplicador reentrega tudo do índice 1 (a FSM se reconstrói).
	}
	n.logger.Info("node restored",
		"term", n.currentTerm, "voted_for", n.votedFor, "last_index", n.lastLogIndex())
	return n, nil
}

// Start inicia as goroutines do nó. Chamar uma única vez.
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

// Stop encerra as goroutines e espera todas terminarem. Idempotente.
func (n *Node) Stop() {
	n.mu.Lock()
	cancel := n.cancel
	n.cancel = nil
	n.mu.Unlock() // soltar ANTES do Wait: as goroutines precisam de mu para terminar

	if cancel == nil {
		return
	}
	cancel()
	n.wg.Wait()
}

// State retorna o termo atual e se este nó se considera líder.
func (n *Node) State() (term uint64, isLeader bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.currentTerm, n.role == Leader
}

// LeaderID devolve o líder conhecido do termo atual ("" se desconhecido).
// É uma dica para redirect: pode estar desatualizada no instante seguinte.
func (n *Node) LeaderID() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.leaderID
}

// Propose anexa um comando ao log do líder e retorna o índice e o termo
// em que ele foi colocado (Figure 2, Leaders: "If command received from
// client: append entry to local log").
//
// NÃO espera o commit. O comando foi aplicado quando chega no applyCh uma
// ApplyMsg com este Index E este Term. Se chegar uma com este Index e Term
// diferente, a entrada foi sobrescrita (o líder caiu antes do commit) e o
// comando se perdeu.
func (n *Node) Propose(cmd []byte) (index, term uint64, err error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.role != Leader {
		return 0, 0, ErrNotLeader
	}

	n.log = append(n.log, LogEntry{
		Term:    n.currentTerm,
		Command: append([]byte(nil), cmd...), // cópia: o chamador pode reutilizar cmd
	})
	n.persist()

	index = n.lastLogIndex()
	n.logger.Debug("command proposed", "term", n.currentTerm, "index", index)

	n.advanceCommitIndex() // cluster de 1 nó commita na hora
	notify(n.replicateNow)
	return index, n.currentTerm, nil
}

// notify envia um sinal sem bloquear. Com buffer 1, vários sinais
// seguidos viram um só: quem acorda processa tudo que estiver pendente.
// Com canal nil (Node montado à mão em teste unitário), não faz nada.
func notify(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// applier entrega as entradas commitadas no applyCh, em ordem.
// Figure 2, All Servers: "If commitIndex > lastApplied: increment
// lastApplied, apply log[lastApplied] to state machine".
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

			// Envio SEM lock: se a FSM estiver lenta, só o aplicador espera;
			// eleição e replicação continuam.
			select {
			case n.applyCh <- msg:
			case <-ctx.Done():
				return
			}
		}
	}
}
