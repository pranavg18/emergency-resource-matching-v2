// Command coordinator routes storage operations to the shard that owns each
// key, tracks storage nodes through registration and heartbeats, fails over
// to in-sync replicas and drives recovery sync.
//
// Settings come from the environment (DATA_DIR, HEARTBEAT_INTERVAL_MS,
// HEARTBEAT_TIMEOUT_MS, LOG_LEVEL). `coordinator healthcheck` checks a running
// coordinator's /healthz, for container health checks in images without curl.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/pranavg18/emergency-resource-matching-v2/internal/contract"
	"github.com/pranavg18/emergency-resource-matching-v2/internal/coordinator"
	"github.com/pranavg18/emergency-resource-matching-v2/internal/httpx"
	"github.com/pranavg18/emergency-resource-matching-v2/internal/metrics"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "healthcheck" {
		os.Exit(httpx.HealthCheck("http://127.0.0.1:8000/healthz"))
	}
	listen := flag.String("listen", ":8000", "address to listen on")
	flag.Parse()
	if err := run(*listen); err != nil {
		fmt.Fprintf(os.Stderr, "coordinator: %v\n", err)
		os.Exit(1)
	}
}

func run(listen string) error {
	cfg, err := coordinator.ConfigFromEnv(os.Getenv)
	if err != nil {
		return err
	}
	level, err := httpx.ParseLevel(cfg.LogLevel)
	if err != nil {
		return err
	}
	logger := httpx.NewLogger(os.Stdout, level, "service", "coordinator")
	signalled, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	ctx, retire := context.WithCancelCause(signalled)
	defer retire(nil)

	// The registry asks for a sync whenever it admits a node as SYNCING; the
	// manager is created just below because it needs the router's shard locks.
	var syncer *coordinator.SyncManager
	registry := coordinator.NewRegistry(contract.ShardCount, func(id string) { syncer.Request(id) }, logger)
	if err := restore(registry, cfg.DataDir); err != nil {
		return err
	}
	nodes := &coordinator.Nodes{
		Client:     httpx.NewClient(),
		Generation: registry.Generation(),
		// Nothing this process remembers can be trusted any more. Started again,
		// it reads what the newer coordinator saved.
		Replaced: func(reason string) { retire(fmt.Errorf("replaced by a newer coordinator: %s", reason)) },
	}
	router := coordinator.NewRouter(registry, nodes, logger)
	syncer = coordinator.NewSyncManager(registry, router, nodes, logger)
	timings := coordinator.NewMetrics()
	router.Metrics, syncer.Metrics = timings, timings
	set := metrics.New(registry, timings)
	detector := &coordinator.FailureDetector{
		Registry:    registry,
		Router:      router,
		Interval:    time.Duration(cfg.HeartbeatIntervalMS) * time.Millisecond,
		Timeout:     time.Duration(cfg.HeartbeatTimeoutMS) * time.Millisecond,
		RequestSync: syncer.Request,
		Logger:      logger,
	}
	go detector.Run(ctx)

	api := &coordinator.API{Config: cfg, Registry: registry, Router: router, Nodes: nodes, Metrics: set.Handler()}
	logger.Info(fmt.Sprintf("coordinator started, generation %d", registry.Generation()))
	if err := httpx.Serve(ctx, listen, httpx.Wrap(api.Routes(), logger, coordinator.QuietPaths, set.ObserveHTTP), logger); err != nil {
		return err
	}
	if signalled.Err() == nil {
		return context.Cause(ctx)
	}
	return nil
}

// restore gives the registry the state the last process saved in dataDir, and
// saves it back with a new generation. That also shows now, not at the first
// write, whether saving works.
func restore(registry *coordinator.Registry, dataDir string) error {
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return err
	}
	if err := coordinator.LockDir(dataDir); err != nil {
		return err
	}
	state := coordinator.StateFile{Path: filepath.Join(dataDir, coordinator.StateFileName)}
	saved, err := state.Load(contract.ShardCount)
	if err != nil {
		return err
	}
	registry.Restore(saved, state.Save)
	return registry.Persist()
}
