// Package httpapi expõe o KV por HTTP. Os handlers são adaptadores finos:
// traduzem HTTP <-> chamadas ao kv e erros -> status codes.
package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/Andersoncrs5/nabu/internal/kv"
)

// KV é o que a API precisa do kv.Store (definida aqui, quem consome).
type KV interface {
	Get(ctx context.Context, key string) (value string, found bool, err error)
	Set(ctx context.Context, key, value string) error
	Delete(ctx context.Context, key string) error
}

// Cluster é o que a API precisa do raft.Node para status e redirect.
type Cluster interface {
	State() (term uint64, isLeader bool)
	LeaderID() string
}

// Config da API.
type Config struct {
	NodeID   string
	KV       KV
	Cluster  Cluster
	HTTPAddr map[string]string // ID do nó -> endereço HTTP (para redirect)
	Timeout  time.Duration     // tempo máximo por operação; padrão 3s
	Logger   *slog.Logger
}

type api struct{ cfg Config }

const maxValueBytes = 1 << 20 // 1 MiB

// New devolve o http.Handler com as rotas:
//
//	GET    /kv/{key}  -> 200 valor | 404
//	PUT    /kv/{key}  -> 204 (corpo = valor)
//	DELETE /kv/{key}  -> 204
//	GET    /status    -> 200 JSON {id, term, is_leader, leader}
//
// Em um follower, as rotas /kv respondem 307 com Location apontando para o
// líder (curl -L segue e reenvia o mesmo método e corpo), ou 503 se o
// líder é desconhecido (eleição em andamento).
func New(cfg Config) http.Handler {
	if cfg.Timeout == 0 {
		cfg.Timeout = 3 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	a := &api{cfg: cfg}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /kv/{key}", a.get)
	mux.HandleFunc("PUT /kv/{key}", a.put)
	mux.HandleFunc("DELETE /kv/{key}", a.delete)
	mux.HandleFunc("GET /status", a.status)
	return mux
}

func (a *api) get(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), a.cfg.Timeout)
	defer cancel()

	value, found, err := a.cfg.KV.Get(ctx, r.PathValue("key"))
	if err != nil {
		a.writeError(w, r, err)
		return
	}
	if !found {
		http.Error(w, "key not found", http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	io.WriteString(w, value)
}

func (a *api) put(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxValueBytes))
	if err != nil {
		http.Error(w, "value too large or unreadable", http.StatusRequestEntityTooLarge)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), a.cfg.Timeout)
	defer cancel()

	if err := a.cfg.KV.Set(ctx, r.PathValue("key"), string(body)); err != nil {
		a.writeError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *api) delete(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), a.cfg.Timeout)
	defer cancel()

	if err := a.cfg.KV.Delete(ctx, r.PathValue("key")); err != nil {
		a.writeError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *api) status(w http.ResponseWriter, r *http.Request) {
	term, isLeader := a.cfg.Cluster.State()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"id":        a.cfg.NodeID,
		"term":      term,
		"is_leader": isLeader,
		"leader":    a.cfg.Cluster.LeaderID(),
	})
}

// writeError traduz os erros do kv no contrato HTTP:
//
//	ErrNotLeader          -> 307 para o líder (não foi proposto: retry seguro)
//	ErrLeadershipLost     -> 503 (não foi aplicado: retry seguro)
//	timeout               -> 504 (resultado DESCONHECIDO: pode ter sido aplicado)
//	outros                -> 500
func (a *api) writeError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, kv.ErrNotLeader):
		leader := a.cfg.Cluster.LeaderID()
		addr, ok := a.cfg.HTTPAddr[leader]
		if !ok || leader == a.cfg.NodeID {
			w.Header().Set("Retry-After", "1")
			http.Error(w, "no leader known, retry later", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("X-Nabu-Leader", leader)
		http.Redirect(w, r, "http://"+addr+r.URL.RequestURI(), http.StatusTemporaryRedirect)
	case errors.Is(err, kv.ErrLeadershipLost):
		w.Header().Set("Retry-After", "1")
		http.Error(w, "leadership changed, command not applied, retry", http.StatusServiceUnavailable)
	case errors.Is(err, context.DeadlineExceeded):
		http.Error(w, "timeout: result unknown, command may or may not have been applied", http.StatusGatewayTimeout)
	default:
		a.cfg.Logger.Error("request failed", "method", r.Method, "path", r.URL.Path, "err", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
	}
}
