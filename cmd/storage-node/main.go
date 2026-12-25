// Command storage-node serves one shard replica: a versioned key-value store
// in a SQLite file, which registers with the coordinator and heartbeats.
//
// Settings come from the environment (NODE_ID, SHARD_ID, NODE_URL, DATA_DIR,
// COORDINATOR_URL, LOG_LEVEL). `storage-node healthcheck` checks a running
// node's /healthz, for container health checks in images without curl.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/pranavg18/emergency-resource-matching-v2/internal/httpx"
	"github.com/pranavg18/emergency-resource-matching-v2/internal/metrics"
	"github.com/pranavg18/emergency-resource-matching-v2/internal/node"
	"github.com/pranavg18/emergency-resource-matching-v2/internal/store"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "healthcheck" {
		os.Exit(httpx.HealthCheck("http://127.0.0.1:8080/healthz"))
	}
	listen := flag.String("listen", ":8080", "address to listen on")
	flag.Parse()
	if err := run(*listen); err != nil {
		fmt.Fprintf(os.Stderr, "storage-node: %v\n", err)
		os.Exit(1)
	}
}

func run(listen string) error {
	cfg, err := node.ConfigFromEnv(os.Getenv)
	if err != nil {
		return err
	}
	level, err := httpx.ParseLevel(cfg.LogLevel)
	if err != nil {
		return err
	}
	logger := httpx.NewLogger(os.Stdout, level, "service", "storage-node", "node_id", cfg.NodeID, "shard", cfg.Shard)
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return err
	}
	dbPath := filepath.Join(cfg.DataDir, store.FileName)
	st, err := store.Open(dbPath)
	if err != nil {
		return err
	}
	defer st.Close()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	generation, err := st.Generation()
	if err != nil {
		return err
	}
	gate := node.NewGate(generation, st.SaveGeneration)
	client := httpx.NewClient()
	set := metrics.New()
	api := &node.API{
		Config:  cfg,
		Store:   st,
		Gate:    gate,
		Metrics: set.Handler(),
		Syncer:  &node.Syncer{Store: st, Gate: gate, Fence: node.NewFence(), Client: client},
	}
	heartbeat := &node.Heartbeat{
		Config:  cfg,
		Client:  client,
		Gate:    gate,
		Logger:  logger,
		StoreID: st.ID(),
		MaxVersion: func() (int64, error) {
			stats, err := st.Stats()
			return stats.MaxVersion, err
		},
	}
	go heartbeat.Run(ctx)
	logger.Info(fmt.Sprintf("storage node %s (shard %d) started, data in %s", cfg.NodeID, cfg.Shard, dbPath))
	return httpx.Serve(ctx, listen, httpx.Wrap(api.Routes(), logger, node.QuietPaths, set.ObserveHTTP), logger)
}
