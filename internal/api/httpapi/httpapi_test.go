package httpapi

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Andersoncrs5/nabu/internal/kv"
)

type fakeKV struct {
	data map[string]string
	err  error
}

func (f *fakeKV) Get(_ context.Context, key string) (string, bool, error) {
	if f.err != nil {
		return "", false, f.err
	}
	v, ok := f.data[key]
	return v, ok, nil
}
func (f *fakeKV) Set(_ context.Context, key, value string) error {
	if f.err != nil {
		return f.err
	}
	f.data[key] = value
	return nil
}
func (f *fakeKV) Delete(_ context.Context, key string) error {
	if f.err != nil {
		return f.err
	}
	delete(f.data, key)
	return nil
}

type fakeCluster struct {
	leader string
}

func (f fakeCluster) State() (uint64, bool) { return 3, f.leader == "n1" }
func (f fakeCluster) LeaderID() string      { return f.leader }

func TestAPI(t *testing.T) {
	tests := []struct {
		name       string
		kvErr      error
		leader     string
		method     string
		path       string
		body       string
		wantStatus int
		wantBody   string
		wantLoc    string
	}{
		{name: "put", leader: "n1", method: "PUT", path: "/kv/a", body: "1", wantStatus: 204},
		{name: "get existente", leader: "n1", method: "GET", path: "/kv/x", wantStatus: 200, wantBody: "42"},
		{name: "get inexistente", leader: "n1", method: "GET", path: "/kv/nope", wantStatus: 404},
		{name: "delete", leader: "n1", method: "DELETE", path: "/kv/x", wantStatus: 204},
		{name: "follower redireciona", kvErr: fmt.Errorf("wrap: %w", kv.ErrNotLeader), leader: "n2",
			method: "PUT", path: "/kv/a", body: "1", wantStatus: 307, wantLoc: "http://127.0.0.1:8002/kv/a"\},
		{name: "sem líder conhecido", kvErr: kv.ErrNotLeader, leader: "",
			method: "GET", path: "/kv/a", wantStatus: 503},
		{name: "liderança perdida", kvErr: kv.ErrLeadershipLost, leader: "n1",
			method: "PUT", path: "/kv/a", body: "1", wantStatus: 503},
		{name: "timeout é desconhecido", kvErr: fmt.Errorf("wait: %w", context.DeadlineExceeded), leader: "n1",
			method: "PUT", path: "/kv/a", body: "1", wantStatus: 504},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := New(Config{
				NodeID:   "n1",
				KV:       &fakeKV{data: map[string]string{"x": "42"}, err: tt.kvErr},
				Cluster:  fakeCluster{leader: tt.leader},
				HTTPAddr: map[string]string{"n1": "127.0.0.1:8001", "n2": "127.0.0.1:8002"},
			})
			req := httptest.NewRequest(tt.method, tt.path, strings.NewReader(tt.body))
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)

			if rec.Code != tt.wantStatus {
				t.Errorf("status = %d, want %d (body %q)", rec.Code, tt.wantStatus, rec.Body.String())
			}
			if tt.wantBody != "" && rec.Body.String() != tt.wantBody {
				t.Errorf("body = %q, want %q", rec.Body.String(), tt.wantBody)
			}
			if tt.wantLoc != "" && rec.Header().Get("Location") != tt.wantLoc {
				t.Errorf("Location = %q, want %q", rec.Header().Get("Location"), tt.wantLoc)
			}
		})
	}
}

var _ http.Handler = New(Config{})
