package coordinator

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"
)

type outcome int

const (
	done outcome = iota
	retry
	abandon
)

const (
	syncFirstBackoff = 500 * time.Millisecond
	syncMaxBackoff   = 5 * time.Second
)

// SyncManager brings SYNCING nodes back into the in-sync set.
//
// A sync starts on its own goroutine whenever the registry admits a node as
// SYNCING: never inside the register or heartbeat handler, where a slow sync
// would delay the reply and get the node marked DOWN again.
//
// Each attempt makes two passes against the shard's current primary:
//
//  1. Without the shard lock, so writes keep flowing while the bulk is copied.
//  2. With the shard lock held, so no write can land mid-pass: the node becomes
//     an exact copy, then joins the in-sync set as an UP replica in the same
//     locked section. From that moment it receives and holds every
//     acknowledged write.
//
// An attempt that cannot finish (no primary up, a node call fails, the
// primary changed in between) is retried with backoff. The sync is abandoned
// if the node stops being SYNCING (for example it went DOWN); it is requested
// again when the node is re-admitted.
//
// Every pass carries a new epoch, larger than any this coordinator issued
// before. The node refuses a pass older than one it has seen, or one of an
// earlier coordinator, and makes a superseded pass stop before it writes again.
//
// A request that arrives while the node's worker is already finishing is not
// dropped: it is recorded as pending, and the worker checks for it in the same
// locked step in which it would otherwise exit.
type SyncManager struct {
	Metrics *Metrics // may be nil

	registry *Registry
	router   *Router
	nodes    *Nodes
	logger   *slog.Logger

	mu        sync.Mutex
	running   map[string]bool
	pending   map[string]bool
	stopped   bool
	lastEpoch int64

	// attempt and sleep are fields so tests can script them.
	attempt func(nodeID string) outcome
	sleep   func(time.Duration)
}

// NewSyncManager returns a manager with nothing running.
func NewSyncManager(registry *Registry, router *Router, nodes *Nodes, logger *slog.Logger) *SyncManager {
	m := &SyncManager{registry: registry, router: router, nodes: nodes, logger: logger,
		running: map[string]bool{}, pending: map[string]bool{}, sleep: time.Sleep}
	m.attempt = m.attemptOnce
	return m
}

// Stop makes every sync give up at its next step: another coordinator leads.
func (m *SyncManager) Stop() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.stopped = true
}

func (m *SyncManager) isStopped() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.stopped
}

// NextEpoch is larger than every epoch issued before by this process.
func (m *SyncManager) NextEpoch() int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lastEpoch = max(m.lastEpoch+1, time.Now().UnixNano())
	return m.lastEpoch
}

// Request makes sure a sync of nodeID runs. Safe to call repeatedly.
func (m *SyncManager) Request(nodeID string) {
	m.mu.Lock()
	if m.running[nodeID] {
		m.pending[nodeID] = true // the running worker will pick it up
		m.mu.Unlock()
		return
	}
	m.running[nodeID] = true
	m.mu.Unlock()
	go m.run(nodeID)
}

// Running reports whether a worker is active for nodeID.
func (m *SyncManager) Running(nodeID string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.running[nodeID]
}

// finish retires the worker unless a request arrived meanwhile; true means
// keep going.
func (m *SyncManager) finish(nodeID string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.pending[nodeID] {
		delete(m.pending, nodeID)
		return true
	}
	delete(m.running, nodeID)
	return false
}

func (m *SyncManager) run(nodeID string) {
	backoff, started := syncFirstBackoff, time.Now()
	for {
		result := m.safeAttempt(nodeID)
		if result == retry {
			m.sleep(backoff)
			backoff = min(backoff*2, syncMaxBackoff)
			continue
		}
		if m.Metrics != nil && result == done {
			m.Metrics.synced(m.registry.Node(nodeID).Shard, time.Since(started))
		}
		if !m.finish(nodeID) {
			return
		}
		backoff, started = syncFirstBackoff, time.Now()
	}
}

func (m *SyncManager) safeAttempt(nodeID string) (result outcome) {
	defer func() {
		if p := recover(); p != nil {
			m.logger.Error(fmt.Sprintf("sync of %s failed unexpectedly: %v", nodeID, p))
			result = retry
		}
	}()
	return m.attempt(nodeID)
}

func (m *SyncManager) pass(node, source *NodeInfo, final bool) bool {
	body := map[string]any{"source_url": source.URL, "source_store_id": source.StoreID, "source_writes": source.Writes,
		"final": final, "epoch": m.NextEpoch()}
	reply, err := m.nodes.call(context.Background(), http.MethodPost, *node, "/internal/sync/run", nil, body, SyncCallTimeout)
	if err != nil {
		m.logger.Warn(fmt.Sprintf("sync pass (final=%t) failed: %v", final, err))
		return false
	}
	if reply.Status != http.StatusOK {
		m.logger.Warn(fmt.Sprintf("sync pass (final=%t) answered %d: %.200s", final, reply.Status, reply.Raw))
		return false
	}
	return true
}

func (m *SyncManager) attemptOnce(nodeID string) outcome {
	node := m.registry.Node(nodeID)
	if node == nil || node.State != Syncing || m.isStopped() {
		return abandon
	}
	primary := m.registry.Primary(node.Shard)
	if primary == nil {
		return retry // nothing to copy from until a primary is up
	}
	if !m.pass(node, primary, false) {
		return retry
	}

	lock := m.router.ShardLock(node.Shard)
	lock.Lock()
	defer lock.Unlock()
	node = m.registry.Node(nodeID)
	if node == nil || node.State != Syncing {
		return abandon
	}
	current := m.registry.Primary(node.Shard)
	if current == nil || current.NodeID != primary.NodeID || current.StoreID != primary.StoreID {
		return retry // the primary changed under us: start over
	}
	if !m.pass(node, current, true) {
		return retry
	}
	m.registry.MarkInSync(nodeID, node.StoreID)
	// Saved now rather than at the next write, so that this node may also lead
	// after a restart. If it fails, the node is in sync all the same.
	if err := m.registry.Persist(); err != nil {
		m.logger.Error(fmt.Sprintf("%s is in sync, but: %v", nodeID, err))
	}
	return done
}
