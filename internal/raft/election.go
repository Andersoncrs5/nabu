package raft

import (
	"context"
	"math/rand/v2"
	"time"
)

// ---------- Helpers (todos exigem n.mu travado) ----------

// lastLogIndex: com o sentinela em log[0], o último índice é len-1.
func (n *Node) lastLogIndex() uint64 {
	return uint64(len(n.log) - 1)
}

// lastLogTerm: termo da última entrada (0 se só houver o sentinela).
func (n *Node) lastLogTerm() uint64 {
	return n.log[len(n.log)-1].Term
}

// quorum: maioria do cluster (peers + este nó). 3 -> 2, 5 -> 3.
// peers é imutável, então não exige mu.
func (n *Node) quorum() int {
	return (len(n.peers)+1)/2 + 1
}

// resetElectionTimer sorteia um novo prazo em [min, max).
// O sorteio evita que todos expirem juntos e dividam votos (§5.2).
func (n *Node) resetElectionTimer() {
	spread := n.electionTimeoutMax - n.electionTimeoutMin
	n.electionDeadline = time.Now().Add(n.electionTimeoutMin + rand.N(spread))
}

// becomeFollower volta a Follower; se term for maior, adota o termo e
// limpa o voto (Figure 2, All Servers).
// votedFor só é limpo quando o termo MUDA: limpar no mesmo termo
// permitiria dois votos no mesmo termo, ou seja, dois líderes.
func (n *Node) becomeFollower(term uint64) {
	if term > n.currentTerm {
		n.currentTerm = term
		n.votedFor = ""
		n.persist()
	}
	if n.role == Leader {
		// Ex-líder: o prazo dele estava parado. Sem reset, ele
		// iniciaria uma eleição imediatamente após cair.
		n.resetElectionTimer()
	}
	n.role = Follower
	n.leaderID = ""
	n.logger.Info("became follower", "term", n.currentTerm)
}

// isLogUpToDate: o log (lastIndex, lastTerm) é pelo menos tão
// atualizado quanto o nosso? (§5.4.1)
// Termo da última entrada decide; comprimento só desempata.
func (n *Node) isLogUpToDate(lastIndex, lastTerm uint64) bool {
	myTerm := n.lastLogTerm()
	if lastTerm != myTerm {
		return lastTerm > myTerm
	}
	return lastIndex >= n.lastLogIndex()
}

// ---------- Lado do receptor ----------

// HandleRequestVote processa um RequestVote recebido
// (Figure 2, RequestVote RPC, Receiver implementation).
// Chamado pela implementação do Transport quando o RPC chega.
func (n *Node) HandleRequestVote(args *RequestVoteArgs) *RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	// All Servers: termo maior no RPC -> adota e vira follower.
	// Vem ANTES da regra 1 para que a resposta já leve o termo novo.
	if args.Term > n.currentTerm {
		n.becomeFollower(args.Term) // persiste o termo novo
	}

	reply := &RequestVoteReply{Term: n.currentTerm}

	// Regra 1: candidato de termo velho.
	if args.Term < n.currentTerm {
		n.logger.Debug("vote denied: stale term",
			"term", n.currentTerm, "candidate", args.CandidateID, "candidate_term", args.Term)
		return reply
	}

	// Regra 2: (a) ainda posso votar nele e (b) o log dele está em dia.
	canVote := n.votedFor == "" || n.votedFor == args.CandidateID
	if canVote && n.isLogUpToDate(args.LastLogIndex, args.LastLogTerm) {
		n.votedFor = args.CandidateID
		n.persist() // o voto precisa estar no disco ANTES da resposta
		// Students' Guide: resetar o timer SÓ ao conceder o voto.
		n.resetElectionTimer()
		reply.VoteGranted = true
	}

	n.logger.Debug("RequestVote handled",
		"term", n.currentTerm, "candidate", args.CandidateID, "granted", reply.VoteGranted)
	return reply
}

// ---------- Timer e lado do candidato ----------

// ticker verifica a cada 10ms se o prazo de eleição passou.
// Polling em vez de time.Timer: resetar é só atribuir um campo sob o
// lock que já temos, sem as armadilhas de Stop/Reset do Timer.
func (n *Node) ticker(ctx context.Context) {
	t := time.NewTicker(10 * time.Millisecond)
	defer t.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}

		n.mu.Lock()
		if n.role != Leader && time.Now().After(n.electionDeadline) {
			n.startElection(ctx)
		}
		n.mu.Unlock()
	}
}

// startElection: Figure 2, Rules for Servers, Candidates.
// Exige n.mu travado. Não bloqueia: os RPCs rodam em goroutines.
func (n *Node) startElection(ctx context.Context) {
	n.currentTerm++
	n.role = Candidate
	n.votedFor = n.id // vota em si mesmo
	n.leaderID = ""
	n.persist() // termo e voto no disco antes de pedir votos
	n.resetElectionTimer()

	// args é compartilhado entre as goroutines: SOMENTE LEITURA.
	args := &RequestVoteArgs{
		Term:         n.currentTerm,
		CandidateID:  n.id,
		LastLogIndex: n.lastLogIndex(),
		LastLogTerm:  n.lastLogTerm(),
	}
	n.logger.Info("starting election", "term", args.Term)

	// votes é protegido por n.mu (só é tocado com o lock).
	votes := 1
	if votes >= n.quorum() { // cluster de 1 nó
		n.becomeLeader(ctx)
		return
	}

	for _, peer := range n.peers {
		n.wg.Add(1)
		go func() {
			defer n.wg.Done()
			n.requestVote(ctx, peer, args, &votes)
		}()
	}
}

// requestVote envia um RequestVote e processa a resposta.
// Padrão: RPC SEM lock, depois trava e revalida.
func (n *Node) requestVote(ctx context.Context, peer string, args *RequestVoteArgs, votes *int) {
	rpcCtx, cancel := context.WithTimeout(ctx, n.rpcTimeout)
	defer cancel()

	reply, err := n.transport.RequestVote(rpcCtx, peer, args)
	if err != nil {
		n.logger.Debug("RequestVote failed", "term", args.Term, "peer", peer, "err", err)
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	// All Servers: alguém tem termo maior -> desistimos.
	if reply.Term > n.currentTerm {
		n.becomeFollower(reply.Term)
		return
	}

	// Resposta velha: a eleição que a originou já acabou.
	if n.role != Candidate || n.currentTerm != args.Term {
		return
	}

	if !reply.VoteGranted {
		return
	}
	*votes++
	if *votes >= n.quorum() {
		n.becomeLeader(ctx)
	}
}

// becomeLeader: Figure 2, Leaders. Exige n.mu travado.
func (n *Node) becomeLeader(ctx context.Context) {
	n.role = Leader
	n.leaderID = n.id

	// nextIndex = último índice do líder + 1 (otimista);
	// matchIndex = 0 (pessimista).
	next := n.lastLogIndex() + 1
	n.nextIndex = make(map[string]uint64, len(n.peers))
	n.matchIndex = make(map[string]uint64, len(n.peers))
	for _, p := range n.peers {
		n.nextIndex[p] = next
		n.matchIndex[p] = 0
	}

	n.logger.Info("became leader", "term", n.currentTerm, "last_index", n.lastLogIndex())

	// O loop morre sozinho quando este nó deixa de ser líder DESTE termo.
	term := n.currentTerm
	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		n.leaderLoop(ctx, term)
	}()
}
