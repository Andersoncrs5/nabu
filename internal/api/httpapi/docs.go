package httpapi

import (
	_ "embed"
	"net/http"
)

// openAPISpec é a especificação OpenAPI 3.1 da API HTTP, embutida no
// binário. Ao mudar uma rota ou um status em httpapi.go, atualize o
// openapi.yaml junto (o docs_test.go confere se as rotas batem).
//
//go:embed openapi.yaml
var openAPISpec []byte

// As duas UIs são HTML estático que carrega JS/CSS de CDN e lê o spec de
// /openapi.yaml. Assim o projeto continua sem dependências Go. Para rodar
// offline, baixe os assets e sirva-os com go:embed também.

const scalarHTML = `<!doctype html>
<html lang="pt-BR">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Nabu · API Reference</title>
</head>
<body>
  <div id="app"></div>
  <script src="https://cdn.jsdelivr.net/npm/@scalar/api-reference"></script>
  <script>
    Scalar.createApiReference('#app', {
      url: '/openapi.yaml',
      theme: 'purple',
      hideClientButton: false,
    })
  </script>
</body>
</html>
`

const swaggerHTML = `<!doctype html>
<html lang="pt-BR">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Nabu · Swagger UI</title>
  <link rel="stylesheet" href="https://unpkg.com/swagger-ui-dist@5/swagger-ui.css">
</head>
<body>
  <div id="swagger-ui"></div>
  <script src="https://unpkg.com/swagger-ui-dist@5/swagger-ui-bundle.js" crossorigin></script>
  <script>
    window.ui = SwaggerUIBundle({
      url: '/openapi.yaml',
      dom_id: '#swagger-ui',
      deepLinking: true,
      tryItOutEnabled: true,
    })
  </script>
</body>
</html>
`

// registerDocs adiciona as rotas de documentação ao mux:
//
//	GET /openapi.yaml  spec OpenAPI 3.1
//	GET /docs          Scalar
//	GET /swagger       Swagger UI
//
// Nenhuma delas passa pelo Raft: respondem em qualquer nó, até sem quorum.
func registerDocs(mux *http.ServeMux) {
	mux.HandleFunc("GET /openapi.yaml", serveSpec)
	mux.HandleFunc("GET /docs", serveHTML(scalarHTML))
	mux.HandleFunc("GET /swagger", serveHTML(swaggerHTML))
}

func serveSpec(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/yaml; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	w.Write(openAPISpec)
}

func serveHTML(page string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write([]byte(page))
	}
}