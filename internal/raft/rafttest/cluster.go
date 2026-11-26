package rafttest

import (
	"bytes"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/Andersoncrs5/nabu/internal/raft"
)

// Cluster sobe N nós numa Network em memória, coleta o que cada um aplica
// e permite derrubar (Crash) e religar (Restart) nós.
//
// Nodes e o mapa de storages só são alterados pela goroutine do teste.
// mu protege o que os coletores de applyCh escrevem (applied, lastIdx).
type Cluster struct {
	t      testing.TB
	Net    *Network
	IDs    []string
	Nodes  map[string]*raft.Node
	logger *slog.Logger

	storages  map[string]*MemoryStorage
	stopApply map[string]chan struct{}
	wg        sync.WaitGroup // coletores vivos

	mu      sync.Mutex
	applied map[string]map[uint64][]byte // id -> índice -> comando (encarnação atual)
	lastIdx map[string]uint64            // id -> último índice aplicado
}

// NewCluster cria e inicia 'size' nós (n1..nN).
// Logs ficam desligados; rode com NABU_TEST_LOG=1 para vê-los.
func NewCluster(t testing.TB, size int) *Cluster {
	t.Helper()

	var handler slog.Handler = slog.NewTextHandler(io.Discard, nil)
	if os.Getenv("NABU_TEST_LOG") != "" {
		handler = slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug})
	}

	c := &Cluster{
		t:         t,
		Net:       NewNetwork(),
		Nodes:     make(map[string]*raft.Node, size),
		logger:    slog.New(handler),
		storages:  make(map[string]*MemoryStorage, size),
		stopApply: make(map[string]chan struct{}, size),
		applied:   make(map[string]map[uint64][]byte, size),
		lastIdx:   make(map[string]uint64, size),
	}
	for i := 1; i <= size; i++ {
		id := fmt.Sprintf("n%d", i)
		c.IDs = append(c.IDs, id)
		c.storages[id] = NewMemoryStorage()
	}
	for _, id := range c.IDs {
		c.start(id)
	}

	t.Cleanup(func() {
		for _, id := range c.IDs {
			c.Nodes[id].Stop()
			close(c.stopApply[id])
		}
		c.wg.Wait()
	})
	return c
}

// start cria um Node novo para id, com o storage atual de id, e o inicia.
func (c *Cluster) start(id string) {
	c.t.Helper()

	applyCh := make(chan raft.ApplyMsg)
	node, err := raft.NewNode(raft.Config{
		ID:        id,
		Peers:     others(c.IDs, id),
		Transport: c.Net.Transport(id),
		Storage:   c.storages[id],
		ApplyCh:   applyCh,
		Logger:    c.logger,
	})
	if err != nil {
		c.t.Fatalf("NewNode(%s): %v", id, err)
	}

	c.mu.Lock()
	c.applied[id] = make(map[uint64][]byte) // nova encarnação reaplica do índice 1
	c.lastIdx[id] = 0
	c.mu.Unlock()

	done := make(chan struct{})
	c.stopApply[id] = done
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		for {
			select {
			case msg := <-applyCh:
				c.record(id, msg)
			case <-done:
				return
			}
		}
	}()

	c.Nodes[id] = node
	c.Net.Register(id, node)
	node.Start()
}

// record guarda uma entrada aplicada e confere duas propriedades:
//   - cada nó aplica em ordem, sem buracos (índice = último + 1);
//   - State Machine Safety (§5.4.3): nenhum nó aplica um comando
//     diferente de outro no mesmo índice.
//
// Roda na goroutine do coletor: usa Errorf (Fatalf só vale na goroutine do teste).
func (c *Cluster) record(id string, msg raft.ApplyMsg) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if msg.Index != c.lastIdx[id]+1 {
		c.t.Errorf("%s applied index %d out of order (last was %d)", id, msg.Index, c.lastIdx[id])
	}
	c.lastIdx[id] = msg.Index

	for other, applied := range c.applied {
		if cmd, ok := applied[msg.Index]; ok && !bytes.Equal(cmd, msg.Command) {
			c.t.Errorf("index %d: %s applied %q but %s applied %q (State Machine Safety violated)",
				msg.Index, id, msg.Command, other, cmd)
		}
	}
	c.applied[id][msg.Index] = append([]byte(nil), msg.Command...)
}

// Crash simula a queda do processo: isola, para o nó e preserva o "disco".
//
// O storage é trocado por uma cópia: RPCs em voo ainda podem chegar ao
// Node antigo e mandá-lo persistir; num crash real o processo morto não
// escreve mais nada no disco, então o Node antigo fica com o storage velho.
func (c *Cluster) Crash(id string) {
	c.t.Helper()
	c.Net.Disconnect(id)
	c.Nodes[id].Stop()
	close(c.stopApply[id])

	st, err := c.storages[id].Load()
	if err != nil {
		c.t.Fatalf("Load(%s): %v", id, err)
	}
	fresh := NewMemoryStorage()
	if err := fresh.Save(st); err != nil {
		c.t.Fatalf("Save(%s): %v", id, err)
	}
	c.storages[id] = fresh
}

// Restart sobe um Node novo para id a partir do storage salvo e reconecta.
func (c *Cluster) Restart(id string) {
	c.t.Helper()
	c.start(id)
	c.Net.Reconnect(id)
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

// CheckOneLeader espera até 2s por um líder entre os nós CONECTADOS e o
// devolve. Falha se algum termo tiver mais de um líder (Election Safety).
// Líderes em termos diferentes podem coexistir (um ex-líder isolado ainda
// acha que é líder); vale o do maior termo.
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

// CheckNoLeader falha se algum nó CONECTADO se considerar líder.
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

// NCommitted diz quantos nós já aplicaram o índice e com qual comando.
func (c *Cluster) NCommitted(index uint64) (count int, cmd []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, applied := range c.applied {
		if got, ok := applied[index]; ok {
			count++
			cmd = got
		}
	}
	return count, cmd
}

// One propõe cmd ao líder (tentando cada nó conectado) até que pelo menos
// 'expected' nós o apliquem. Devolve o índice. Falha após 10s.
// Se o líder cair no meio, tenta de novo: o comando pode acabar aplicado
// duas vezes, o que é aceitável aqui (dedup é assunto do v2).
func (c *Cluster) One(cmd []byte, expected int) uint64 {
	c.t.Helper()

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for _, id := range c.IDs {
			if !c.Net.IsConnected(id) {
				continue
			}
			index, _, err := c.Nodes[id].Propose(cmd)
			if err != nil {
				continue // não é líder
			}

			wait := time.Now().Add(2 * time.Second)
			for time.Now().Before(wait) {
				if n, got := c.NCommitted(index); n >= expected && bytes.Equal(got, cmd) {
					return index
				}
				time.Sleep(20 * time.Millisecond)
			}
			break // não commitou a tempo: procurar líder de novo
		}
		time.Sleep(50 * time.Millisecond)
	}

	c.t.Fatalf("One(%q, %d): not committed within 10s", cmd, expected)
	return 0
}
