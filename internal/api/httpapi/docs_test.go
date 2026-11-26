package httpapi

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestDocsRoutes(t *testing.T) {
	h := New(Config{
		NodeID:  "n1",
		KV:      &fakeKV{data: map[string]string{}},
		Cluster: fakeCluster{leader: "n1"},
	})

	tests := []struct {
		path        string
		contentType string
		contains    string
	}{
		{"/openapi.yaml", "application/yaml", "openapi: 3.1.0"},
		{"/docs", "text/html", "Scalar.createApiReference"},
		{"/swagger", "text/html", "SwaggerUIBundle"},
	}
	for _, tt := range tests {
		t.Run(tt.path, func(t *testing.T) {
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, httptest.NewRequest("GET", tt.path, nil))

			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200", rec.Code)
			}
			if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, tt.contentType) {
				t.Errorf("Content-Type = %q, want prefix %q", ct, tt.contentType)
			}
			if !strings.Contains(rec.Body.String(), tt.contains) {
				t.Errorf("body does not contain %q", tt.contains)
			}
		})
	}
}

func TestSpecCoversRoutes(t *testing.T) {
	spec := string(openAPISpec)

	routes := map[string][]string{
		"/kv/{key}": {"get", "put", "delete"},
		"/status":   {"get"},
	}
	for path, methods := range routes {
		block := pathBlock(t, spec, path)
		for _, m := range methods {
			if !strings.Contains(block, "\n    "+m+":") {
				t.Errorf("openapi.yaml: %s sem método %s", path, strings.ToUpper(m))
			}
		}
	}
}

func pathBlock(t *testing.T, spec, path string) string {
	t.Helper()
	start := strings.Index(spec, "\n  "+path+":\n")
	if start < 0 {
		t.Fatalf("openapi.yaml: path %s não documentado", path)
	}
	rest := spec[start+1:]
	end := len(rest)
	for _, marker := range []string{"\n  /", "\ncomponents:"} {
		if i := strings.Index(rest[1:], marker); i >= 0 && i+1 < end {
			end = i + 1
		}
	}
	return rest[:end]
}