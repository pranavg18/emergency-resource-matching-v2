// Command coordinator routes storage operations to the shard that owns each
// key, tracks storage nodes through registration and heartbeats, fails over
// to in-sync replicas and drives recovery sync.
//
// Settings come from the environment (HEARTBEAT_INTERVAL_MS,
// HEARTBEAT_TIMEOUT_MS, LOG_LEVEL). `coordinator healthcheck` checks a running
// coordinator's /healthz, for container health checks in images without curl.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/pranavg18/emergency-resource-matching-v2/internal/contract"
	"github.com/pranavg18/emergency-resource-matching-v2/internal/coordinator"
	"github.com/pranavg18/emergency-resource-matching-v2/internal/httpx"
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
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	client := httpx.NewClient()
	// The registry asks for a sync whenever it admits a node as SYNCING; the
	// manager is created just below because it needs the router's shard locks.
	var syncer *coordinator.SyncManager
	registry := coordinator.NewRegistry(contract.ShardCount, func(id string) { syncer.Request(id) }, logger)
	router := coordinator.NewRouter(registry, client, logger)
	syncer = coordinator.NewSyncManager(registry, router, client, logger)
	detector := &coordinator.FailureDetector{
		Registry:    registry,
		Router:      router,
		Interval:    time.Duration(cfg.HeartbeatIntervalMS) * time.Millisecond,
		Timeout:     time.Duration(cfg.HeartbeatTimeoutMS) * time.Millisecond,
		RequestSync: syncer.Request,
		Logger:      logger,
	}
	go detector.Run(ctx)

	api := &coordinator.API{Config: cfg, Registry: registry, Router: router, Client: client}
	logger.Info("coordinator started")
	return httpx.Serve(ctx, listen, httpx.Wrap(api.Routes(), logger, coordinator.QuietPaths), logger)
}
