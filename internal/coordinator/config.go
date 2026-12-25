package coordinator

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Peer is one coordinator of the group. HTTP and Raft are host:port.
type Peer struct {
	Name string
	HTTP string
	Raft string
}

// Config is read once from the environment at startup.
type Config struct {
	HeartbeatIntervalMS int64
	HeartbeatTimeoutMS  int64
	DataDir             string // holds this coordinator's copy of the group's state
	LogLevel            string

	Self  Peer
	Peers []Peer // the whole group, this coordinator included
	// ElectionTimeout is how long the others wait for a silent leader before
	// they elect a new one, up to twice that.
	ElectionTimeout time.Duration
}

// alone is the group's only member when COORDINATOR_PEERS is not set.
var alone = Peer{Name: "coordinator"}

// parsePeers reads "name=host:http-port:raft-port", separated by commas.
func parsePeers(raw string) ([]Peer, error) {
	var peers []Peer
	seen := map[string]bool{}
	for _, item := range strings.Split(raw, ",") {
		name, address, _ := strings.Cut(strings.TrimSpace(item), "=")
		parts := strings.Split(address, ":")
		if name == "" || strings.Contains(name, "/") || len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
			return nil, fmt.Errorf("COORDINATOR_PEERS must list name=host:http-port:raft-port, got %q", item)
		}
		if seen[name] {
			return nil, fmt.Errorf("COORDINATOR_PEERS lists %s twice", name)
		}
		seen[name] = true
		peers = append(peers, Peer{Name: name, HTTP: parts[0] + ":" + parts[1], Raft: parts[0] + ":" + parts[2]})
	}
	return peers, nil
}

// group reads which coordinators there are and which of them this one is.
func (cfg *Config) group(getenv func(string) string) error {
	raw := strings.TrimSpace(getenv("COORDINATOR_PEERS"))
	if raw == "" {
		cfg.Self, cfg.Peers = alone, []Peer{alone}
		return nil
	}
	var err error
	if cfg.Peers, err = parsePeers(raw); err != nil {
		return err
	}
	name := strings.TrimSpace(getenv("COORDINATOR_NAME"))
	for _, peer := range cfg.Peers {
		if peer.Name == name {
			cfg.Self = peer
			return nil
		}
	}
	return fmt.Errorf("COORDINATOR_NAME must be one of the names in COORDINATOR_PEERS, got %q", name)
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

// ConfigFromEnv reads the coordinator's settings. DATA_DIR has no default:
// coordinators that forget the in-sync sets may lose writes when they restart.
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
	election, err := positiveInt(getenv, "ELECTION_TIMEOUT_MS", 1000)
	if err != nil {
		return cfg, err
	}
	cfg.ElectionTimeout = time.Duration(election) * time.Millisecond
	if err := cfg.group(getenv); err != nil {
		return cfg, err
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
