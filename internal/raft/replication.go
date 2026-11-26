package raft

import (
	"context"
	"time"
)

// ---------- Lado do follower ----------

// HandleAppendEntries processa um AppendEntries recebido
// (Figure 2, AppendEntries RPC, Receiver implementation).
func (n *Node) HandleAppendEntries(args *AppendEntriesArgs) *AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	// Regra 1: líder de termo velho. A resposta leva o nosso termo,
	// e ele vai descobrir que foi substituído.
	if args.Term < n.currentTerm {
		n.logger.Debug("AppendEntries rejected: stale term",
			"term", n.currentTerm, "leader", args.LeaderID, "leader_term", args.Term)
		return &AppendEntriesReply{Term: n.currentTerm}
	}

	// Daqui para baixo: args.Term >= currentTerm, é o líder legítimo do termo.
	switch {
	case args.Term > n.currentTerm:
		// All Servers: termo maior -> adota e vira follower (persiste).
		n.becomeFollower(args.Term)
	case n.role == Candidate:
		// Mesmo termo: alguém venceu a eleição que eu disputava (§5.2).
		n.becomeFollower(args.Term)
	case n.role == Leader:
		// Mesmo termo e eu também sou líder: Election Safety violada.
		n.logger.Error("two leaders in the same term",
			"term", n.currentTerm, "other_leader", args.LeaderID)
		return &AppendEntriesReply{Term: n.currentTerm}
	}

	n.leaderID = args.LeaderID
	// Students' Guide: reset ao receber AppendEntries do líder ATUAL,
	// mesmo que a checagem de log abaixo falhe (o líder está vivo).
	n.resetElectionTimer()

	reply := &AppendEntriesReply{Term: n.currentTerm}

	// Regra 2: consistência (§5.3). Preciso ter a entrada PrevLogIndex
	// com termo PrevLogTerm. PrevLogIndex == 0 sempre passa (sentinela).
	if args.PrevLogIndex > n.lastLogIndex() {
		// Log curto demais: o líder deve recomeçar logo depois do meu fim.
		reply.ConflictIndex = n.lastLogIndex() + 1
		return reply
	}
	if t := n.log[args.PrevLogIndex].Term; t != args.PrevLogTerm {
		// Divergência: pular para a primeira entrada do termo conflitante.
		// Reenviar entradas a mais é seguro; recuar de 1 em 1 é só lento.
		i := args.PrevLogIndex
		for i > 1 && n.log[i-1].Term == t {
			i--
		}
		reply.ConflictIndex = i
		return reply
	}

	// Regras 3 e 4: truncar SÓ em conflito; anexar o que falta.
	// Um AE atrasado com menos entradas não pode apagar entradas que já
	// confirmamos: o líder pode tê-las contado para commitar.
	changed := false
	for i, entry := range args.Entries {
		idx := args.PrevLogIndex + 1 + uint64(i)
		if idx <= n.lastLogIndex() && n.log[idx].Term == entry.Term {
			continue // já tenho (Log Matching: mesmo índice + termo = mesma entrada)
		}
		// Além do fim (idx == len) ou conflito: corta em idx e anexa o resto.
		// Cópia explícita: o log não pode compartilhar memória com args.
		n.log = append(n.log[:idx], cloneEntries(args.Entries[i:])...)
		changed = true
		break
	}
	if changed {
		n.persist() // log no disco ANTES de responder Success
	}

	// Regra 5: commitIndex = min(leaderCommit, última entrada NOVA).
	// "Nova" = verificada por este AE, não o fim do log (que pode ter
	// restos de um líder antigo). E commitIndex nunca diminui.
	if args.LeaderCommit > n.commitIndex {
		lastNew := args.PrevLogIndex + uint64(len(args.Entries))
		if c := min(args.LeaderCommit, lastNew); c > n.commitIndex {
			n.commitIndex = c
			notify(n.applyNotify)
		}
	}

	reply.Success = true
	return reply
}

func cloneEntries(entries []LogEntry) []LogEntry {
	return append([]LogEntry(nil), entries...)
}

// ---------- Lado do líder ----------

// leaderLoop: Figure 2, Leaders: "upon election: send initial empty
// AppendEntries RPCs (heartbeat) to each server; repeat during idle
// periods". Roda enquanto este nó for líder do termo 'term'.
// Heartbeat e replicação são o mesmo RPC: cada rodada manda a cada peer
// o que ele ainda não tem (nada, se estiver em dia).
func (n *Node) leaderLoop(ctx context.Context, term uint64) {
	// Primeira rodada imediata: anuncia a vitória antes que algum
	// follower expire o timer e inicie outra eleição.
	if !n.broadcastAppendEntries(ctx, term) {
		return
	}

	t := time.NewTicker(n.heartbeatInterval)
	defer t.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		case <-n.replicateNow: // Propose: não esperar o próximo tick
		}
		if !n.broadcastAppendEntries(ctx, term) {
			return // não sou mais líder deste termo
		}
	}
}

// broadcastAppendEntries dispara uma rodada de AppendEntries.
// Devolve false se este nó não é mais líder do termo 'term'.
// Função separada para usar Lock + defer Unlock sem "defer dentro de for".
func (n *Node) broadcastAppendEntries(ctx context.Context, term uint64) bool {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.role != Leader || n.currentTerm != term {
		return false
	}

	for _, peer := range n.peers {
		// Um args POR PEER: cada follower está num ponto diferente do log.
		next := n.nextIndex[peer] // >= 1
		prev := next - 1
		args := &AppendEntriesArgs{
			Term:         term,
			LeaderID:     n.id,
			PrevLogIndex: prev,
			PrevLogTerm:  n.log[prev].Term,
			// Cópia: se este nó virar follower e truncar o log, o slice
			// original seria sobrescrito enquanto o RPC está em voo.
			Entries:      cloneEntries(n.log[next:]),
			LeaderCommit: n.commitIndex,
		}

		n.wg.Add(1)
		go func() {
			defer n.wg.Done()
			n.sendAppendEntries(ctx, peer, args)
		}()
	}
	return true
}

// sendAppendEntries envia um AppendEntries e processa a resposta.
// Padrão: RPC SEM lock, depois trava e revalida.
func (n *Node) sendAppendEntries(ctx context.Context, peer string, args *AppendEntriesArgs) {
	rpcCtx, cancel := context.WithTimeout(ctx, n.rpcTimeout)
	defer cancel()

	reply, err := n.transport.AppendEntries(rpcCtx, peer, args) // SEM lock
	if err != nil {
		n.logger.Debug("AppendEntries failed", "term", args.Term, "peer", peer, "err", err)
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	// All Servers: alguém está num termo maior -> fui substituído.
	if reply.Term > n.currentTerm {
		n.becomeFollower(reply.Term)
		return
	}
	// Resposta velha: não sou mais líder do termo que mandou o RPC.
	if n.role != Leader || n.currentTerm != args.Term {
		return
	}

	if reply.Success {
		// O peer tem tudo até PrevLogIndex + len(Entries).
		// Respostas podem chegar fora de ordem: matchIndex nunca diminui.
		match := args.PrevLogIndex + uint64(len(args.Entries))
		if match > n.matchIndex[peer] {
			n.matchIndex[peer] = match
		}
		n.nextIndex[peer] = n.matchIndex[peer] + 1
		n.advanceCommitIndex()
		return
	}

	// Falha de consistência: recuar nextIndex. Só se nextIndex ainda é o
	// que este RPC usou; senão a resposta é velha e já foi tratada.
	if n.nextIndex[peer] == args.PrevLogIndex+1 {
		next := max(reply.ConflictIndex, 1)
		next = min(next, args.PrevLogIndex) // sempre recua ao menos 1
		n.nextIndex[peer] = max(next, 1)
		notify(n.replicateNow) // tentar de novo já
	}
}

// advanceCommitIndex: Figure 2, Leaders: "If there exists an N such that
// N > commitIndex, a majority of matchIndex[i] >= N, and
// log[N].term == currentTerm: set commitIndex = N" (§5.3, §5.4).
// Exige n.mu travado.
//
// A condição log[N].term == currentTerm é a regra da Figure 8: uma
// entrada de termo antigo pode estar na maioria e ainda assim ser
// sobrescrita por um líder futuro. Ela só é commitada indiretamente,
// quando uma entrada do termo atual depois dela é commitada.
func (n *Node) advanceCommitIndex() {
	for N := n.lastLogIndex(); N > n.commitIndex; N-- {
		if n.log[N].Term != n.currentTerm {
			// Os termos no log nunca diminuem: daqui para trás só há
			// termos antigos, que não podem ser commitados por contagem.
			return
		}
		count := 1 // o próprio líder tem todas as entradas
		for _, p := range n.peers {
			if n.matchIndex[p] >= N {
				count++
			}
		}
		if count >= n.quorum() {
			n.commitIndex = N
			n.logger.Debug("commit advanced", "term", n.currentTerm, "index", N)
			notify(n.applyNotify)
			return
		}
	}
}
