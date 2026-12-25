// Command coordinator routes storage operations to the shard that owns each
// key, tracks storage nodes through registration and heartbeats, fails over
// to in-sync replicas and drives recovery sync. Several of them form a group:
// one leads and does all this, and another takes over if it fails.
//
// Settings come from the environment (DATA_DIR, COORDINATOR_NAME,
// COORDINATOR_PEERS, ELECTION_TIMEOUT_MS, HEARTBEAT_INTERVAL_MS,
// HEARTBEAT_TIMEOUT_MS, LOG_LEVEL). Without COORDINATOR_PEERS it is on its own. `coordinator healthcheck` checks a running
// coordinator's /healthz, for container health checks in images without curl.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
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
	logger := httpx.NewLogger(os.Stdout, level, "service", "coordinator", "coordinator", cfg.Self.Name)
	group, err := coordinator.OpenGroup(cfg, contract.ShardCount, logger)
	if err != nil {
		return err
	}
	signalled, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	ctx, retire := context.WithCancelCause(context.Background())
	defer retire(nil)

	timings := coordinator.NewMetrics()
	front := coordinator.NewFront(cfg, group, timings, logger, retire)
	context.AfterFunc(signalled, func() {
		if len(cfg.Peers) > 1 {
			front.HandOver()
			time.Sleep(lastCalls)
		}
		retire(nil)
	})
	set := metrics.New(front, timings)
	front.Metrics = set.Handler()
	go func() {
		if err := group.Run(ctx, front.Serve); err != nil {
			retire(err)
		}
	}()
	logger.Info("coordinator started")
	err = httpx.Serve(ctx, listen, httpx.Wrap(front.Routes(), logger, coordinator.QuietPaths, set.ObserveHTTP), logger)
	if cause := context.Cause(ctx); err == nil && cause != context.Canceled {
		err = cause
	}
	return errors.Join(err, group.Close())
}

// lastCalls is how long a coordinator that gave up the lead passes calls on,
// until callers have stopped using it.
const lastCalls = time.Second
