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

	"go.opentelemetry.io/otel"

	"github.com/Andersoncrs5/nabu/internal/api/httpapi"
	"github.com/Andersoncrs5/nabu/internal/kv"
	"github.com/Andersoncrs5/nabu/internal/raft"
	"github.com/Andersoncrs5/nabu/internal/storage/file"
	"github.com/Andersoncrs5/nabu/internal/telemetry"
	"github.com/Andersoncrs5/nabu/internal/transport/netrpc"
)

var version = "dev"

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
	logFormat := flag.String("log-format", "text", "formato dos logs no stderr: text ou json")
	httpListen := flag.String("http-listen", "", "endereço de escuta HTTP (padrão: o httpAddr deste nó em -cluster)")
	otelEndpoint := flag.String("otel-endpoint", "", "coletor OTLP/HTTP host:porta (ex.: localhost:4318); vazio desliga a telemetria")
	sampleRatio := flag.Float64("trace-sample", 1.0, "fração de traces amostrados, de 0 a 1")
	flag.Parse()

	level := slog.LevelInfo
	if *debug {
		level = slog.LevelDebug
	}

	members, err := parseCluster(*clusterFlag)
	if err != nil {
		return err
	}
	self, ok := members[*id]
	if !ok {
		return fmt.Errorf("-id %q not found in -cluster", *id)
	}

	tel, err := telemetry.Setup(context.Background(), telemetry.Config{
		Endpoint:       *otelEndpoint,
		ServiceName:    "nabu",
		ServiceVersion: version,
		InstanceID:     *id,
		SampleRatio:    *sampleRatio,
	})
	if err != nil {
		return err
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := tel.Shutdown(ctx); err != nil {
			fmt.Fprintln(os.Stderr, "nabu: telemetry shutdown:", err)
		}
	}()

	stderr, err := stderrHandler(*logFormat, level)
	if err != nil {
		return err
	}
	logger := slog.New(tel.Handler(stderr, level))
	slog.SetDefault(logger)

	if n := len(members); n%2 == 0 {
		logger.Warn("even cluster size tolerates no more failures than size-1", "size", n)
	}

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

	raftMetrics, err := telemetry.NewRaftMetrics(otel.GetMeterProvider())
	if err != nil {
		return fmt.Errorf("raft metrics: %w", err)
	}

	applyCh := make(chan raft.ApplyMsg)
	node, err := raft.NewNode(raft.Config{
		ID:        *id,
		Peers:     peers,
		Transport: transport,
		Storage:   storage,
		ApplyCh:   applyCh,
		Logger:    logger,
		Metrics:   raftMetrics,
	})
	if err != nil {
		return err
	}
	if err := raftMetrics.Observe(node, storage); err != nil {
		return fmt.Errorf("raft gauges: %w", err)
	}
	store := kv.New(node, logger)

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

	listen := *httpListen
	if listen == "" {
		listen = self.httpAddr
	}
	httpServer := &http.Server{
		Addr: listen,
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

	logger.Info("nabu node up",
		"node_id", *id, "version", version,
		"raft", self.raftAddr, "http", listen, "advertise", self.httpAddr,
		"telemetry", tel.Enabled())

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

}

func stderrHandler(format string, level slog.Level) (slog.Handler, error) {
	opts := &slog.HandlerOptions{Level: level}
	switch format {
	case "text":
		return slog.NewTextHandler(os.Stderr, opts), nil
	case "json":
		return slog.NewJSONHandler(os.Stderr, opts), nil
	default:
		return nil, fmt.Errorf("-log-format: %q: want text or json", format)
	}
}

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