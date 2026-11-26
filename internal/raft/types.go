package raft

import "fmt"

// Role é o papel do nó no protocolo (§5.1).
// Todo nó começa como Follower; vira Candidate quando o timer de eleição
// expira e vira Leader ao receber votos da maioria.
type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

// String permite que o slog imprima "leader" em vez de "2".
func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	default:
		return fmt.Sprintf("Role(%d)", int(r))
	}
}

// LogEntry é uma entrada do log replicado.
// Figure 2: "each entry contains command for state machine, and term
// when entry was received by leader (first index is 1)".
//
// Campos exportados porque o storage e o transporte precisam serializá-los
// (gob ignora campos não exportados).
//
// Não há campo Index: com o sentinela em log[0] e sem snapshots, o índice
// de uma entrada é a sua posição no slice. Ele volta no v4 (snapshots).
type LogEntry struct {
	Term    uint64
	Command []byte // opaco: o raft não sabe que é um comando KV
}

// ApplyMsg é o que o raft entrega no applyCh quando uma entrada é
// commitada (Figure 2, All Servers: "If commitIndex > lastApplied:
// increment lastApplied, apply log[lastApplied] to state machine").
//
// Command aponta para a memória do log: o consumidor NÃO deve alterá-lo.
type ApplyMsg struct {
	Index   uint64 // casa com o índice devolvido por Propose
	Term    uint64 // se diferente do termo devolvido por Propose, o comando se perdeu
	Command []byte
}

// RequestVoteArgs: Figure 2, RequestVote RPC, "Arguments".
type RequestVoteArgs struct {
	Term         uint64 // termo do candidato
	CandidateID  string // candidato pedindo o voto
	LastLogIndex uint64 // índice da última entrada do log do candidato (§5.4)
	LastLogTerm  uint64 // termo dessa entrada (§5.4)
}

// RequestVoteReply: Figure 2, RequestVote RPC, "Results".
type RequestVoteReply struct {	Term        uint64 // currentTerm do receptor, para o candidato se atualizar
	VoteGranted bool   // tru = o candidato recebeu este voto
}

// AppendEntriesArgs: Figure 2, AppendEntries RPC, "Arguments".
// Heartbeat = AppendEntries com Entries vazio.
type AppendEntriesArgs struct {
	Term         uint64     // termo do líder
	LeaderID     string     // para o follower redirecionar clientes
	PrevLogIndex uint64     // índice da entrada imediatamente anterior às novas
	PrevLogTerm  uint64     // termo dessa entrada
	Entries      []LogEntry // vazio no heartbeat
	LeaderCommit uint64     // commitIndex do líder
}

// AppendEntriesReply: Figure 2, AppendEntries RPC, "Results".
type AppendEntriesReply struct {
	Term    uint64 // currentTerm do receptor, para o líder se atualizar
	Success bool   // true se o follower tinha a entrada PrevLogIndex/PrevLogTerm

	// ConflictIndex (otimização, não está na Figure 2; ver §5.3, fim):
	// quando Success é false por inconsistência, diz ao líder de onde
	// recomeçar, em vez de recuar nextIndex de 1 em 1.
	ConflictIndex uint64
}

// PersistentState é o estado que precisa sobreviver a um crash
// (Figure 2, "Persistent state on all servers").
type PersistentState struct {
	CurrentTerm uint64
	VotedFor    string
	Log         []LogEntry // inclui o sentinela em Log[0]
}
