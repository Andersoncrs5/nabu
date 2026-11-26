package raft

import "fmt"

// Storage persiste o estado da Figure 2 que precisa sobreviver a crashes.
//
// Contrato: quando Save retorna nil, o estado está em armazenamento
// estável (fsync feito). O raft só responde a um RPC que alterou
// currentTerm, votedFor ou log DEPOIS de Save retornar.
//
// v1 grava o estado inteiro a cada Save: simples e correto, mas O(tamanho
// do log). Um WAL incremental fica para o v3+.
type Storage interface {
	Save(st PersistentState) error
	// Load devolve o estado salvo; um estado zero (Log vazio) significa
	// "nunca salvou nada" e o nó começa do zero.
	Load() (PersistentState, error)
}

// persist grava currentTerm, votedFor e log. Exige n.mu travado.
//
// Fica sob o lock de propósito: se soltássemos o lock para gravar, outro
// RPC poderia ser respondido com base num estado ainda não durável.
// O custo é que o nó fica parado durante o fsync.
//
// Falha de disco é fatal (panic): o Raft assume nós "fail-stop". Um nó
// que continua respondendo sem conseguir persistir pode votar duas vezes
// no mesmo termo após reiniciar, quebrando a Election Safety. Parar é a
// única resposta segura. Não é fluxo normal, por isso não viola a regra
// "nunca panic no fluxo normal".
func (n *Node) persist() {
	if n.storage == nil {
		// Só em testes unitários que montam o Node à mão.
		// NewNode exige Storage.
		return
	}
	err := n.storage.Save(PersistentState{
		CurrentTerm: n.currentTerm,
		VotedFor:    n.votedFor,
		Log:         n.log,
	})
	if err != nil {
		panic(fmt.Sprintf("raft: node %s: persist failed, stopping (fail-stop): %v", n.id, err))
	}
}
