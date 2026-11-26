# Nabu

A distributed key-value database written in Go, with the **Raft
consensus protocol implemented from scratch** (without `hashicorp/raft`
or `etcd/raft`). A learning project: correctness and testing take
priority over the number of features.

> **Status: v1.** Elections, replication, persistence with `fsync`, KV
> operations (`Set`/`Get`/`Delete`), a documented HTTP API (OpenAPI 3.1,
> Scalar, and Swagger UI), and TCP transport (`net/rpc`). Zero external
> dependencies: standard library only.

## Table of Contents

- [Requirements](#requirements)
- [Running a 3-node cluster](#running-a-3-node-cluster)
- [Flags](#flags)
- [HTTP API](#http-api)
- [API Documentation (OpenAPI, Scalar, Swagger)](#api-documentation)
- [Architecture](#architecture)
- [Raft rules, as I understand them](#raft-rules-as-i-understand-them)
- [Tests](#tests)
- [Known limitations](#known-limitations-next-milestones)
- [References](#references)

## Requirements

- Go version specified in `go.mod`
- `curl` for manual testing

## Running a 3-node cluster

```bash
C=n1=127.0.0.1:9001/127.0.0.1:8001,n2=127.0.0.1:9002/127.0.0.1:8002,n3=127.0.0.1:9003/127.0.0.1:8003

go run ./cmd/nabu -id n1 -cluster $C   # terminal 1
go run ./cmd/nabu -id n2 -cluster $C   # terminal 2
go run ./cmd/nabu -id n3 -cluster $C   # terminal 3
```

```bash
curl -L -X PUT -d world localhost:8001/kv/hello   # 204
curl -L localhost:8002/kv/hello                   # world
curl -L -X DELETE localhost:8003/kv/hello         # 204
curl localhost:8001/status                       # {"id":"n1","is_leader":true,...}
```

Any node accepts requests: a follower responds with **307** and points
to the leader, and `curl -L` follows the redirect. Stop the leader
(`Ctrl+C` or `kill -9`): in less than a second, another node takes over,
and the data remains available.

## Flags

---

Flag Default Description

---

`-id` --- (required) ID of this node; it must exist
in `-cluster`

`-cluster` --- (required) All members, including this
one:
`id=raftAddr/httpAddr,...`

`-data` `data` Data directory; each node uses
`<data>/<id>/raft-state.gob`

`-debug` `false` Protocol debug logs (votes,
AppendEntries, commit)

---

Use an odd number of nodes: a 4-node cluster tolerates the same number
of failures as a 3-node cluster (the node logs a warning if the cluster
size is even).

## HTTP API

---

Method Route Body Success Goes through
Raft?

---

`GET` `/kv/{key}` --- `200` + value yes
as  
 `text/plain`

`PUT` `/kv/{key}` Raw value (up `204` yes
to 1 MiB)

`DELETE` `/kv/{key}` --- `204` (even if yes
the key does  
 not exist)

`GET` `/status` --- `200` + JSON no

`GET` `/openapi.yaml` --- OpenAPI 3.1 no
spec

`GET` `/docs` --- Interactive no
reference  
 (Scalar)

`GET` `/swagger` --- Swagger UI no

---

A key must be a single path segment (without `/`). For special
characters, use percent-encoding: `curl -L localhost:8001/kv/user%3A1`.

### Response codes

---

Status Meaning Retry?

---

200 / 204 Applied ---

307 Not the leader; Yes (request was not
`Location` = leader, proposed)
`X-Nabu-Leader` = ID

404 Key does not exist ---
(`GET` only)

413 Value exceeds 1 MiB No
(`PUT` only)

503 No leader or leadership Yes (request was not
was lost; applied)
`Retry-After: 1`

504 Timeout (3 s): Only if the operation
**outcome unknown** is idempotent

---

`PUT` and `DELETE` are idempotent, so retrying them after a 504 is safe.

### `/status`

```json
{ "id": "n2", "term": 3, "is_leader": false, "leader": "n1" }
```

`leader` is empty during an election. Since this endpoint does not go
through Raft, it responds even on an isolated node, making it useful as
a health check.

## API Documentation

Each node serves its own documentation:

---

URL Description

---

`http://localhost:8001/docs` **Scalar**: modern reference with
an embedded HTTP client

`http://localhost:8001/swagger` **Swagger UI**: the classic
interface, with "Try it out"

`http://localhost:8001/openapi.yaml` Raw **OpenAPI 3.1** spec (import it
into Postman, Insomnia, Bruno,
etc.)

---

How it works:

- The spec lives in `internal/api/httpapi/openapi.yaml` and is
  embedded in the binary via `go:embed`. There is no code generation
  or annotation system, and the project remains free of Go
  dependencies.
- The `/docs` and `/swagger` pages are static HTML that load the UI
  JavaScript from CDNs (jsDelivr and unpkg). Without an internet
  connection, the pages will be blank, but `/openapi.yaml` will still
  work.
- `docs_test.go` fails if an API route is not documented in the spec.

**Changed a route or a status code? Update `openapi.yaml` as well.**

> **Using "Try it" in the UI:** open `/docs` on the **leader** (check
> `/status`). On a follower, the 307 redirects the browser to another
> port (another origin), and because the API does not send CORS headers,
> the browser blocks the response.

To validate the spec locally (optional):

```bash
npx @redocly/cli lint internal/api/httpapi/openapi.yaml
```

## Architecture

```text
cmd/nabu                   composition root: creates and wires the components
internal/api/httpapi       HTTP -> kv (thin adapter) + OpenAPI docs
internal/kv                FSM: map + applyCh consumer
internal/raft              protocol, generic ([]byte + applyCh)
internal/raft/rafttest     in-memory network and storage, cluster helpers
internal/storage/file      persistence with fsync
internal/transport/netrpc  real RPC over TCP
```

Dependencies point inward: `httpapi -> kv -> raft`; `storage/file` and
`transport/netrpc` implement interfaces defined by `raft`; `raft` does
not import any package from this project.

Write flow:

```text
client ──PUT──▶ httpapi ──Set──▶ kv.Store ──Propose──▶ raft (leader)
                                      ▲                     │ AppendEntries
                                      │                     ▼
                                   applyCh ◀── commit ◀── majority of nodes
```

`kv.Store` registers a waiter at the index returned by `Propose` and
waits for the entry to arrive through `applyCh`. If the applied term
differs from the proposed term, another leader has overwritten that
index, and the response is 503.

## Observability

Metrics, logs, and traces powered by **OpenTelemetry**, collected by **Grafana Alloy** and stored in **Prometheus**, **Loki**, and **Tempo**, with dashboards and alerts provisioned in **Grafana**.

```bash
docker compose up -d --build     # 3 nodes + complete observability stack
go run ./cmd/nabu-load -rate 100 # generate load so the dashboards have data to display
```

| URL                          | Description                                     |
| ---------------------------- | ----------------------------------------------- |
| http://localhost:3000        | Grafana → _Nabu_ folder → _Nabu · Raft cluster_ |
| http://localhost:9090/alerts | Prometheus alerts                               |
| http://localhost:12345       | Alloy (pipeline graph)                          |
| http://localhost:8001/docs   | n1 API documentation                            |

Dependency rule: `raft` still depends only on the standard library (it emits events through a `Metrics` interface); `kv` and `httpapi` only use the OTel **API**; the SDK lives in `internal/telemetry` and `cmd/nabu`. Without `-otel-endpoint`, everything defaults to noop.

Grafana correlation: a `PUT` trace shows
`PUT /kv/{key} → kv.set → raft.propose → raft.commit`; from there, you can jump to the logs with the same `trace_id` in Loki, and the latency chart's dots (exemplars) open the trace for that specific request.

### Experiments

```bash
docker compose kill n1     # shuts it down (if it's the leader, observe the election in "Role of Each Node")
docker compose start n1    # rejoins as a follower and receives the log
docker compose pause n2    # freezes the process (heartbeats stop)
docker compose unpause n2

docker network disconnect nabu_default nabu-n3-1
docker network connect nabu_default nabu-n3-1
```

To run the nodes outside Docker while keeping only the observability stack inside Docker:

`go run ./cmd/nabu ... -otel-endpoint localhost:4318`.

## Raft rules, as I understand them

```{=html}
<!-- TODO(Anderson): rewrite each item in my own words. -->
```

**Election (§5.2).** Each node has a randomized timer (150--300 ms). If
it expires without hearing from the leader, the node increments its
term, votes for itself, and requests votes. The node that receives a
majority becomes the leader and sends heartbeats every 50 ms.
Randomizing the timer prevents all nodes from becoming candidates at the
same time.

**One vote per term.** A node votes for at most one candidate per term,
and that vote (`votedFor`) is persisted to disk before the response is
sent. Without this, a node could vote, restart, and vote for another
candidate in the same term: two leaders could emerge.

**Election restriction (§5.4.1).** A node only votes for a candidate
whose log is at least as up-to-date as its own: it compares the term of
the last entry, and the log length is used only to break ties. This
ensures that the winner has all committed entries.

**Replication (§5.3).** The leader sends each follower the entries
starting at `nextIndex`, together with `PrevLogIndex/PrevLogTerm`. The
follower only accepts them if it has the preceding entry (Log Matching:
same index + same term = identical logs up to that point). If it does
not, the leader moves backward and tries again.

**Truncate only on conflict.** A follower only deletes entries when a
new entry has the same index but a different term. A delayed
AppendEntries request containing fewer entries cannot delete entries
that have already been confirmed.

**Commit (§5.3, §5.4.2, Figure 8).** The leader commits entry N when a
majority has `matchIndex >= N` **and** N belongs to the current term.
Entries from older terms are only committed together with an entry from
the current term. The follower uses
`commitIndex = min(leaderCommit, last new entry)` and never decreases
it.

**Persistence.** `currentTerm`, `votedFor`, and the log are persisted to
disk (temporary file + `fsync` + rename + directory `fsync`) before
responding to any RPC that changes them. `commitIndex` and `lastApplied`
are volatile: the leader communicates the commit again, and the KV state
is rebuilt by replaying the log.

## Tests

```bash
go test -race ./...
go test -race -count=10 ./internal/raft/...   # concurrency bugs can be intermittent
NABU_TEST_LOG=1 go test -race -v -run TestReElection ./internal/raft/
```

Cluster tests run 3 nodes on an in-memory network that can disconnect,
shut down, and restart nodes. The `applyCh` collector fails the test if
two nodes apply different commands at the same index (State Machine
Safety). Scenarios include: election, leader failure, loss of quorum, a
follower rejoining, a former leader with divergent entries, and crashes
and restarts of all nodes.

The HTTP API is tested with fakes (`httpapi_test.go`), including error
mapping to 307/503/504, and `docs_test.go` covers the documentation
routes and spec coverage.

## Known limitations (next milestones)

- **v2:** No client deduplication (a retry after a timeout may apply a
  command twice; `Set`/`Delete` are idempotent); gRPC transport; SDK.
- **v3:** `Get` goes through the log (correct, but slow); ReadIndex;
  chaos testing.
- **v4:** No snapshots (the log grows forever, and each save rewrites
  the entire file); no membership changes; no PreVote (an isolated
  node increases its term and disrupts the leader when it rejoins).
- **Docs:** The UIs depend on CDNs; the API has no CORS support, so
  "Try it" only works when the documentation is opened on the leader.

## References

- Ongaro & Ousterhout, _In Search of an Understandable Consensus
  Algorithm (Extended Version)_
- Jon Gjengset, _Students' Guide to Raft_
- MIT 6.5840, _Raft Locking Advice_ and _Raft Structure Advice_
- [OpenAPI 3.1](https://spec.openapis.org/oas/v3.1.0),
  [Scalar](https://github.com/scalar/scalar), [Swagger
  UI](https://github.com/swagger-api/swagger-ui)
