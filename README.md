# Nabu

Banco key-value distribuído em Go, com o protocolo de consenso **Raft
implementado do zero** (sem hashicorp/raft nem etcd/raft). Projeto de
estudo: correção e testes acima de quantidade de features.

> **Estado: v1.** Eleição, replicação, persistência com fsync, KV
> (Set/Get/Delete), API HTTP documentada (OpenAPI 3.1, Scalar e Swagger UI)
> e transporte TCP (net/rpc). Zero dependências externas: só a stdlib.

## Sumário

- [Requisitos](#requisitos)
- [Rodando um cluster de 3 nós](#rodando-um-cluster-de-3-nós)
- [Flags](#flags)
- [API HTTP](#api-http)
- [Documentação da API (OpenAPI, Scalar, Swagger)](#documentação-da-api)
- [Arquitetura](#arquitetura)
- [As regras do Raft, como eu entendi](#as-regras-do-raft-como-eu-entendi)
- [Testes](#testes)
- [Limitações conhecidas](#limitações-conhecidas-próximos-marcos)
- [Referências](#referências)

## Requisitos

- Go na versão do `go.mod`
- `curl` para testar na mão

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

## Flags

| Flag       | Padrão          | Descrição                                                    |
| ---------- | --------------- | ------------------------------------------------------------ |
| `-id`      | — (obrigatória) | ID deste nó; precisa existir em `-cluster`                   |
| `-cluster` | — (obrigatória) | todos os membros, inclusive este: `id=raftAddr/httpAddr,...` |
| `-data`    | `data`          | diretório de dados; cada nó usa `<data>/<id>/raft-state.gob` |
| `-debug`   | `false`         | logs de debug do protocolo (votos, AppendEntries, commit)    |

Use um número ímpar de nós: um cluster de 4 tolera as mesmas falhas que um
de 3 (o nó avisa no log se o tamanho for par).

## API HTTP

| Método   | Rota            | Corpo                 | Sucesso                        | Passa pelo Raft? |
| -------- | --------------- | --------------------- | ------------------------------ | ---------------- |
| `GET`    | `/kv/{key}`     | —                     | `200` + valor em `text/plain`  | sim              |
| `PUT`    | `/kv/{key}`     | valor cru (até 1 MiB) | `204`                          | sim              |
| `DELETE` | `/kv/{key}`     | —                     | `204` (mesmo se não existir)   | sim              |
| `GET`    | `/status`       | —                     | `200` + JSON                   | não              |
| `GET`    | `/openapi.yaml` | —                     | spec OpenAPI 3.1               | não              |
| `GET`    | `/docs`         | —                     | referência interativa (Scalar) | não              |
| `GET`    | `/swagger`      | —                     | Swagger UI                     | não              |

A chave é um único segmento de caminho (sem `/`). Para caracteres
especiais, use percent-encoding: `curl -L localhost:8001/kv/user%3A1`.

### Códigos de resposta

| Status    | Significado                                             | Retry?                           |
| --------- | ------------------------------------------------------- | -------------------------------- |
| 200 / 204 | aplicado                                                | —                                |
| 307       | não sou líder; `Location` = líder, `X-Nabu-Leader` = ID | sim (não foi proposto)           |
| 404       | chave não existe (só `GET`)                             | —                                |
| 413       | valor maior que 1 MiB (só `PUT`)                        | não                              |
| 503       | sem líder ou liderança perdida; `Retry-After: 1`        | sim (não foi aplicado)           |
| 504       | timeout (3 s): **resultado desconhecido**               | só se a operação for idempotente |

`PUT` e `DELETE` são idempotentes, então repetir depois de um 504 é seguro.

### `/status`

```json
{ "id": "n2", "term": 3, "is_leader": false, "leader": "n1" }
```

`leader` vem vazio durante uma eleição. Como não passa pelo Raft, responde
até num nó isolado, o que o torna útil como health check.

## Documentação da API

Cada nó serve a própria documentação:

| URL                                | O que é                                                            |
| ---------------------------------- | ------------------------------------------------------------------ |
| http://localhost:8001/docs         | **Scalar**: referência moderna com cliente HTTP embutido           |
| http://localhost:8001/swagger      | **Swagger UI**: a interface clássica, com "Try it out"             |
| http://localhost:8001/openapi.yaml | spec **OpenAPI 3.1** crua (importe no Postman, Insomnia, Bruno...) |

Como funciona:

- O spec fica em `internal/api/httpapi/openapi.yaml` e entra no binário via
  `go:embed`. Não há geração de código nem anotações, e o projeto continua
  sem dependências Go.
- As páginas `/docs` e `/swagger` são HTML estático que carrega o JS das UIs
  por CDN (jsDelivr e unpkg). Sem internet as páginas abrem em branco, mas o
  `/openapi.yaml` continua funcionando.
- O `docs_test.go` falha se uma rota da API não estiver documentada no spec.
  **Mudou uma rota ou um status? Atualize o `openapi.yaml` junto.**

> **"Try it" pela UI:** abra o `/docs` **no líder** (veja em `/status`).
> Num follower, o 307 manda o navegador para outra porta (outra origem) e,
> como a API não envia headers CORS, o navegador bloqueia a resposta.

Para validar o spec localmente (opcional):

```bash
npx @redocly/cli lint internal/api/httpapi/openapi.yaml
```

## Arquitetura

```
cmd/nabu                   composition root: cria e liga as peças
internal/api/httpapi       HTTP -> kv (adaptador fino) + docs OpenAPI
internal/kv                FSM: map + consumo do applyCh
internal/raft              protocolo, genérico ([]byte + applyCh)
internal/raft/rafttest     rede e storage em memória, helpers de cluster
internal/storage/file      persistência com fsync
internal/transport/netrpc  RPC real sobre TCP
```

As dependências apontam para dentro: `httpapi -> kv -> raft`;
`storage/file` e `transport/netrpc` implementam interfaces definidas pelo
`raft`; o `raft` não importa nenhum pacote do projeto.

Caminho de uma escrita:

```
cliente ──PUT──▶ httpapi ──Set──▶ kv.Store ──Propose──▶ raft (líder)
                                     ▲                     │ AppendEntries
                                     │                     ▼
                                  applyCh ◀── commit ◀── maioria dos nós
```

O `kv.Store` registra um waiter no índice devolvido pelo `Propose` e espera
a entrada sair no `applyCh`. Se o termo aplicado for diferente do termo
proposto, outro líder sobrescreveu aquele índice e a resposta é 503.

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

A API HTTP é testada com fakes (`httpapi_test.go`), incluindo o mapeamento
de erros para 307/503/504, e o `docs_test.go` cobre as rotas de
documentação e a cobertura do spec.

## Limitações conhecidas (próximos marcos)

- **v2:** sem dedup de clientes (um retry após timeout pode aplicar o
  comando duas vezes; Set/Delete são idempotentes); transporte gRPC; SDK.
- **v3:** `Get` passa pelo log (correto, porém lento); ReadIndex; testes de caos.
- **v4:** sem snapshots (o log cresce para sempre e cada save reescreve o
  arquivo inteiro); sem mudança de membros; sem PreVote (um nó isolado
  infla o termo e derruba o líder ao voltar).
- **Docs:** as UIs dependem de CDN; a API não tem CORS, então o "Try it"
  só funciona abrindo a documentação no líder.

## Referências

- Ongaro & Ousterhout, _In Search of an Understandable Consensus Algorithm (Extended Version)_
- Jon Gjengset, _Students' Guide to Raft_
- MIT 6.5840, _Raft Locking Advice_ e _Raft Structure Advice_
- [OpenAPI 3.1](https://spec.openapis.org/oas/v3.1.0), [Scalar](https://github.com/scalar/scalar), [Swagger UI](https://github.com/swagger-api/swagger-ui)
