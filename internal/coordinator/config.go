package coordinator

import (
	"fmt"
	"strconv"
	"strings"
)

// Config is read once from the environment at startup.
type Config struct {
	HeartbeatIntervalMS int64
	HeartbeatTimeoutMS  int64
	DataDir             string // holds the in-sync sets across restarts
	LogLevel            string
}

func positiveInt(getenv func(string) string, name string, def int64) (int64, error) {
	raw := strings.TrimSpace(getenv(name))
	if raw == "" {
		return def, nil
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%s must be an integer, got %q", name, raw)
	}
	if v <= 0 {
		return 0, fmt.Errorf("%s must be positive, got %d", name, v)
	}
	return v, nil
}

// ConfigFromEnv reads the coordinator's settings. DATA_DIR has no default: a
// coordinator that cannot remember its in-sync sets may lose writes when it
// restarts.
func ConfigFromEnv(getenv func(string) string) (Config, error) {
	var cfg Config
	var err error
	if cfg.HeartbeatIntervalMS, err = positiveInt(getenv, "HEARTBEAT_INTERVAL_MS", 2000); err != nil {
		return cfg, err
	}
	if cfg.HeartbeatTimeoutMS, err = positiveInt(getenv, "HEARTBEAT_TIMEOUT_MS", 6000); err != nil {
		return cfg, err
	}
	if cfg.HeartbeatTimeoutMS <= cfg.HeartbeatIntervalMS {
		return cfg, fmt.Errorf("HEARTBEAT_TIMEOUT_MS (%d) must be larger than HEARTBEAT_INTERVAL_MS (%d)",
			cfg.HeartbeatTimeoutMS, cfg.HeartbeatIntervalMS)
	}
	if cfg.DataDir = strings.TrimSpace(getenv("DATA_DIR")); cfg.DataDir == "" {
		return cfg, fmt.Errorf("DATA_DIR is required but not set")
	}
	cfg.LogLevel = strings.ToUpper(strings.TrimSpace(getenv("LOG_LEVEL")))
	if cfg.LogLevel == "" {
		cfg.LogLevel = "INFO"
	}
	return cfg, nil
}
