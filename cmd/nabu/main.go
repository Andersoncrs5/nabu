// Comando nabu sobe um nó do cluster: Raft (net/rpc) + KV + API HTTP.
//
// Exemplo (3 terminais, mesma lista -cluster em todos):
//
//	go run ./cmd/nabu -id n1 -cluster n1=127.0.0.1:9001/127.0.0.1:8001,n2=127.0.0.1:9002/127.0.0.1:8002,n3=127.0.0.1:9003/127.0.0.1:8003
//
// Este arquivo é o composition root: só aqui as peças concretas são
// criadas e ligadas umas às outras. Nenhum pacote interno conhece os outros
// além das interfaces que ele mesmo define.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/Andersoncrs5/nabu/internal/api/httpapi"
	"github.com/Andersoncrs5/nabu/internal/kv"
	"github.com/Andersoncrs5/nabu/internal/raft"
	"github.com/Andersoncrs5/nabu/internal/storage/file"
	"github.com/Andersoncrs5/nabu/internal/transport/netrpc"
)

type member struct {
	raftAddr string
	httpAddr string
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "nabu:", err)
		os.Exit(1)
	}
}

func run() error {
	id := flag.String("id", "", "ID deste nó (ex.: n1)")
	clusterFlag := flag.String("cluster", "", "membros: id=raftAddr/httpAddr,... (todos, inclusive este)")
	dataDir := flag.String("data", "data", "diretório de dados (um subdiretório por nó)")
	debug := flag.Bool("debug", false, "logs de debug do protocolo")
	flag.Parse()

	level := slog.LevelInfo
	if *debug {
		level = slog.LevelDebug
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))

	members, err := parseCluster(*clusterFlag)
	if err != nil {
		return err
	}
	self, ok := members[*id]
	if !ok {
		return fmt.Errorf("-id %q not found in -cluster", *id)
	}
	if n := len(members); n%2 == 0 {
		logger.Warn("even cluster size tolerates no more failures than size-1", "size", n)
	}

	// --- Peças concretas ---
	peerRaft := map[string]string{}
	httpAddrs := map[string]string{}
	var peers []string
	for mid, m := range members {
		httpAddrs[mid] = m.httpAddr
		if mid != *id {
			peerRaft[mid] = m.raftAddr
			peers = append(peers, mid)
		}
	}
	sort.Strings(peers)

	storage, err := file.Open(filepath.Join(*dataDir, *id))
	if err != nil {
		return err
	}
	transport := netrpc.NewTransport(peerRaft)
	defer transport.Close()

	applyCh := make(chan raft.ApplyMsg)
	node, err := raft.NewNode(raft.Config{
		ID:        *id,
		Peers:     peers,
		Transport: transport,
		Storage:   storage,
		ApplyCh:   applyCh,
		Logger:    logger,
	})
	if err != nil {
		return err
	}
	store := kv.New(node, logger)

	// --- Ordem de subida ---
	// 1. servidor Raft (peers podem nos chamar assim que existirmos);
	// 2. FSM consumindo o applyCh (antes do nó, que pode reaplicar o log);
	// 3. nó Raft; 4. API HTTP.
	rpcServer, err := netrpc.Listen(self.raftAddr, node)
	if err != nil {
		return err
	}
	go rpcServer.Serve()
	defer rpcServer.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go store.Run(ctx, applyCh)

	node.Start()
	defer node.Stop()

	httpServer := &http.Server{
		Addr: self.httpAddr,
		Handler: httpapi.New(httpapi.Config{
			NodeID:   *id,
			KV:       store,
			Cluster:  node,
			HTTPAddr: httpAddrs,
			Logger:   logger,
		}),
		ReadHeaderTimeout: 5 * time.Second,
	}
	httpErr := make(chan error, 1)
	go func() { httpErr <- httpServer.ListenAndServe() }()

	logger.Info("nabu node up", "node_id", *id, "raft", self.raftAddr, "http", self.httpAddr)

	// --- Espera sinal ou falha do HTTP; depois desliga em ordem inversa ---
	select {
	case <-ctx.Done():
		logger.Info("shutting down", "node_id", *id)
	case err := <-httpErr:
		if !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("http server: %w", err)
		}
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		logger.Warn("http shutdown", "err", err)
	}
	return nil // defers: node.Stop, rpcServer.Close, transport.Close
}

// parseCluster lê "n1=127.0.0.1:9001/127.0.0.1:8001,n2=...".
func parseCluster(s string) (map[string]member, error) {
	if s == "" {
		return nil, errors.New("-cluster is required")
	}
	members := map[string]member{}
	for _, part := range strings.Split(s, ",") {
		id, addrs, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok {
			return nil, fmt.Errorf("-cluster: %q: want id=raftAddr/httpAddr", part)
		}
		raftAddr, httpAddr, ok := strings.Cut(addrs, "/")
		if !ok || id == "" || raftAddr == "" || httpAddr == "" {
			return nil, fmt.Errorf("-cluster: %q: want id=raftAddr/httpAddr", part)
		}
		if _, dup := members[id]; dup {
			return nil, fmt.Errorf("-cluster: duplicate id %q", id)
		}
		members[id] = member{raftAddr: raftAddr, httpAddr: httpAddr}
	}
	return members, nil
}
