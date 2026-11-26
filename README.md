# Nabu

Banco key-value distribuído em Go, com o protocolo de consenso **Raft
implementado do zero** (sem hashicorp/raft nem etcd/raft). Projeto de
estudo: correção e testes acima de quantidade de features.

> **Estado: v1.** Eleição, replicação, persistência com fsync, KV
> (Set/Get/Delete), API HTTP e transporte TCP (net/rpc).

## Rodando um cluster de 3 nós

```bash
C=n1=127.0.0.1:9001/127.0.0.1:8001,n2=127.0.0.1:9002/127.0.0.1:8002,n3=127.0.0.1:9003/127.0.0.1:8003

go run ./cmd/nabu -id n1 -cluster $C   # terminal 1
go run ./cmd/nabu -id n2 -cluster $C   # terminal 2
go run ./cmd/nabu -id n3 -cluster $C   # terminal 3
```

```bash
curl -L -X PUT -d mundo localhost:8001/kv/ola   # 204
curl -L localhost:8002/kv/ola                   # mundo
curl -L -X DELETE localhost:8003/kv/ola         # 204
curl localhost:8001/status                      # {"id":"n1","is_leader":true,...}
```

Qualquer nó aceita a requisição: um follower responde **307** apontando
para o líder, e o `curl -L` segue o redirect. Derrube o líder (Ctrl+C ou
`kill -9`): em menos de um segundo outro nó assume e os dados continuam lá.

| Status | Significado | Retry? |
|---|---|---|
| 200 / 204 | aplicado | — |
| 307 | não sou líder; `Location` = líder | sim (não foi proposto) |
| 503 | sem líder ou liderança perdida | sim (não foi aplicado) |
| 504 | timeout: **resultado desconhecido** | só se a operação for idempotente |

## Arquitetura

```
cmd/nabu            composition root: cria e liga as peças
internal/api/httpapi   HTTP -> kv (adaptador fino)
internal/kv            FSM: map + consumo do applyCh
internal/raft          protocolo, genérico ([]byte + applyCh)
internal/raft/rafttest rede e storage em memória, helpers de cluster
internal/storage/file  persistência com fsync
internal/transport/netrpc  RPC real sobre TCP
```

As dependências apontam para dentro: `httpapi -> kv -> raft`;
`storage/file` e `transport/netrpc` implementam interfaces definidas pelo
`raft`; o `raft` não importa nenhum pacote do projeto.

## As regras do Raft, como eu entendi

<!-- TODO(Anderson): reescrever cada item com as minhas palavras. -->

**Eleição (§5.2).** Cada nó tem um timer aleatório (150–300 ms). Se ele
expira sem notícias do líder, o nó incrementa o termo, vota em si mesmo e
pede votos. Quem recebe a maioria vira líder e manda heartbeats a cada
50 ms. O sorteio do timer evita que todos se candidatem juntos.

**Um voto por termo.** Um nó vota em no máximo um candidato por termo, e
esse voto (`votedFor`) é gravado em disco antes da resposta. Sem isso, um
nó poderia votar, reiniciar e votar em outro no mesmo termo: dois líderes.

**Restrição de eleição (§5.4.1).** Só vota em quem tem o log pelo menos
tão atualizado: compara o termo da última entrada, e o tamanho só desempata.
Assim, quem vence sempre tem todas as entradas commitadas.

**Replicação (§5.3).** O líder manda a cada follower as entradas a partir
de `nextIndex`, junto com `PrevLogIndex/PrevLogTerm`. O follower só aceita
se tiver essa entrada anterior (Log Matching: mesmo índice + mesmo termo =
logs idênticos até ali). Se não tiver, o líder recua e tenta de novo.

**Truncar só em conflito.** O follower só apaga entradas quando uma nova
tem o mesmo índice e termo diferente. Um AppendEntries atrasado com menos
entradas não pode apagar o que já foi confirmado.

**Commit (§5.3, §5.4.2, Figure 8).** O líder commita a entrada N quando a
maioria tem `matchIndex >= N` **e** N é do termo atual. Entradas de termos
antigos só são commitadas junto com uma do termo atual. O follower usa
`commitIndex = min(leaderCommit, última entrada nova)` e nunca diminui.

**Persistência.** `currentTerm`, `votedFor` e o log vão para o disco
(arquivo temporário + fsync + rename + fsync do diretório) antes de
responder qualquer RPC que os altere. `commitIndex` e `lastApplied` são
voláteis: o líder ensina o commit de novo e o KV se reconstrói reaplicando
o log.

## Testes

```bash
go test -race ./...
go test -race -count=10 ./internal/raft/...   # bugs de concorrência são intermitentes
NABU_TEST_LOG=1 go test -race -v -run TestReElection ./internal/raft/
```

Os testes de cluster rodam 3 nós numa rede em memória que permite
desconectar, derrubar e reiniciar nós. O coletor de `applyCh` falha o teste
se dois nós aplicarem comandos diferentes no mesmo índice (State Machine
Safety). Cenários: eleição, queda do líder, falta de quorum, follower que
volta, ex-líder com entradas divergentes, crash e restart de todos.

## Limitações conhecidas (próximos marcos)

- **v2:** sem dedup de clientes (um retry após timeout pode aplicar o
  comando duas vezes; Set/Delete são idempotentes); transporte gRPC; SDK.
- **v3:** `Get` passa pelo log (correto, porém lento); ReadIndex; testes de caos.
- **v4:** sem snapshots (o log cresce para sempre e cada save reescreve o
  arquivo inteiro); sem mudança de membros; sem PreVote (um nó isolado
  infla o termo e derruba o líder ao voltar).

## Referências

- Ongaro & Ousterhout, *In Search of an Understandable Consensus Algorithm (Extended Version)*
- Jon Gjengset, *Students' Guide to Raft*
- MIT 6.5840, *Raft Locking Advice* e *Raft Structure Advice*
