// Package node is the storage node: the HTTP API over one SQLite store, the
// recovery sync it runs when the coordinator asks, and the loop that
// registers with the coordinator and heartbeats.
package node

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/pranavg18/emergency-resource-matching-v2/internal/contract"
)

// DefaultCoordinatorURL is used when COORDINATOR_URL is not set.
const DefaultCoordinatorURL = "http://coordinator:8000"

// Config is read once from the environment at startup.
type Config struct {
	NodeID         string
	Shard          int
	NodeURL        string
	DataDir        string
	CoordinatorURL string
	LogLevel       string
}

func require(getenv func(string) string, name string) (string, error) {
	value := strings.TrimSpace(getenv(name))
	if value == "" {
		return "", fmt.Errorf("%s is required but not set", name)
	}
	return value, nil
}

// ConfigFromEnv reads the node's settings, checking them in the same order and
// with the same messages as the Python node.
func ConfigFromEnv(getenv func(string) string) (Config, error) {
	var cfg Config
	rawShard, err := require(getenv, "SHARD_ID")
	if err != nil {
		return cfg, err
	}
	shard, err := strconv.Atoi(rawShard)
	if err != nil {
		return cfg, fmt.Errorf("SHARD_ID must be an integer, got %q", rawShard)
	}
	if shard < 0 || shard >= contract.ShardCount {
		return cfg, fmt.Errorf("SHARD_ID must be between 0 and %d, got %d", contract.ShardCount-1, shard)
	}
	cfg.Shard = shard
	if cfg.NodeID, err = require(getenv, "NODE_ID"); err != nil {
		return cfg, err
	}
	if cfg.NodeURL, err = require(getenv, "NODE_URL"); err != nil {
		return cfg, err
	}
	cfg.NodeURL = strings.TrimRight(cfg.NodeURL, "/")
	if cfg.DataDir, err = require(getenv, "DATA_DIR"); err != nil {
		return cfg, err
	}
	cfg.CoordinatorURL = strings.TrimSpace(getenv("COORDINATOR_URL"))
	if cfg.CoordinatorURL == "" {
		cfg.CoordinatorURL = DefaultCoordinatorURL
	}
	cfg.CoordinatorURL = strings.TrimRight(cfg.CoordinatorURL, "/")
	cfg.LogLevel = strings.ToUpper(strings.TrimSpace(getenv("LOG_LEVEL")))
	if cfg.LogLevel == "" {
		cfg.LogLevel = "INFO"
	}
	return cfg, nil
}
