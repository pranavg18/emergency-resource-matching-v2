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

// ConfigFromEnv reads the coordinator's settings, with the Python
// coordinator's defaults and checks.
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
	cfg.LogLevel = strings.ToUpper(strings.TrimSpace(getenv("LOG_LEVEL")))
	if cfg.LogLevel == "" {
		cfg.LogLevel = "INFO"
	}
	return cfg, nil
}
