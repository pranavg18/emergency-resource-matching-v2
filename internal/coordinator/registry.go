// Package coordinator routes storage operations to the shard that owns each
// key, tracks the storage nodes, detects failures and drives recovery sync.
//
// Two kinds of lock, never confused:
//
//   - The registry's own mutex guards membership state. It is held only for
//     in-memory updates, never across a network call.
//   - One mutex per shard (Router.ShardLock) is held around each write (primary
//     then replicas), each role change decided by the failure detector, and
//     the final sync pass. Writes therefore reach every node of a shard in the
//     same order, and the primary cannot change during the final pass.
//
// The Python coordinator used a re-entrant lock for the shard, but nothing
// ever re-acquired it: a write that finds its primary dead marks it DOWN
// through the registry's lock, not the shard's. So a plain sync.Mutex is
// enough, and the functions that must run under it say so in their names
// (…Locked) or doc comments. The registry's one real re-entrant call
// (mark-down-if-stale calling mark-down) is split into an exported method
// and a markDownLocked helper.
package coordinator

import (
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"time"
)

// Node states and roles.
const (
	Up      = "UP"
	Syncing = "SYNCING"
	Down    = "DOWN"

	RolePrimary = "primary"
	RoleReplica = "replica"
)

// ErrUnknownNode is a heartbeat from a node that has not registered (since a
// coordinator restart).
var ErrUnknownNode = errors.New("unknown node")

// RegistryError is a registration that conflicts with what is known.
type RegistryError struct{ Message string }

func (e *RegistryError) Error() string { return e.Message }

// NodeInfo is one storage node as the coordinator sees it.
type NodeInfo struct {
	NodeID        string
	Shard         int
	URL           string
	State         string
	Role          string
	MaxVersion    int64
	LastHeartbeat time.Time // also carries Go's monotonic reading, used for timeouts
}

type shardInfo struct {
	shard   int
	primary string // "" when the shard has none
	inSync  map[string]bool
	nodes   map[string]*NodeInfo
}

// ShardView is a copy of one shard's state, safe to read without the lock.
type ShardView struct {
	Shard   int
	Primary string
	InSync  []string   // sorted
	Nodes   []NodeInfo // sorted by node id
}

// StaleNode is a node that has been silent longer than the timeout.
type StaleNode struct {
	NodeID string
	Shard  int
}

// Registry holds membership in memory. After a coordinator restart it is
// rebuilt from registrations: a node whose heartbeat gets 404 registers
// again.
//
// Admission rule, applied when a node registers and when a node marked DOWN
// heartbeats again:
//
//   - If no other node of the shard is in sync, this node holds every
//     acknowledged write (or the shard is empty): it becomes primary, UP.
//   - Otherwise another node has writes this one may lack. It becomes a
//     SYNCING replica, leaves the in-sync set, and a sync is requested. If it
//     was the primary, an in-sync UP node takes over.
type Registry struct {
	mu          sync.Mutex
	shards      []*shardInfo
	shardOf     map[string]int
	onNeedsSync func(nodeID string) // called without the lock held
	logger      *slog.Logger
	now         func() time.Time
}

// NewRegistry returns an empty registry for shardCount shards.
func NewRegistry(shardCount int, onNeedsSync func(string), logger *slog.Logger) *Registry {
	r := &Registry{shardOf: map[string]int{}, onNeedsSync: onNeedsSync, logger: logger, now: time.Now}
	for s := 0; s < shardCount; s++ {
		r.shards = append(r.shards, &shardInfo{shard: s, inSync: map[string]bool{}, nodes: map[string]*NodeInfo{}})
	}
	if r.onNeedsSync == nil {
		r.onNeedsSync = func(string) {}
	}
	return r
}

// ShardCount is the number of shards.
func (r *Registry) ShardCount() int { return len(r.shards) }

// Register records a node (new, or re-registering after its own restart or
// the coordinator's) and applies the admission rule.
func (r *Registry) Register(nodeID string, shard int, url string, maxVersion int64) (NodeInfo, error) {
	r.mu.Lock()
	if known, ok := r.shardOf[nodeID]; ok && known != shard {
		r.mu.Unlock()
		return NodeInfo{}, &RegistryError{fmt.Sprintf("%s is registered for shard %d, not %d", nodeID, known, shard)}
	}
	info := r.shards[shard]
	node := info.nodes[nodeID]
	if node == nil {
		node = &NodeInfo{NodeID: nodeID, Shard: shard, State: Syncing, Role: RoleReplica}
		info.nodes[nodeID] = node
	}
	node.URL = url
	node.MaxVersion = maxVersion
	node.LastHeartbeat = r.now()
	r.shardOf[nodeID] = shard
	needsSync := r.admitLocked(info, node)
	result := *node
	r.mu.Unlock()

	r.logger.Info(fmt.Sprintf("node %s registered for shard %d: %s %s", nodeID, shard, result.State, result.Role))
	if needsSync {
		r.onNeedsSync(nodeID)
	}
	return result, nil
}

// Heartbeat records that the node is alive. A node marked DOWN is re-admitted.
func (r *Registry) Heartbeat(nodeID string) (NodeInfo, error) {
	r.mu.Lock()
	shard, ok := r.shardOf[nodeID]
	if !ok {
		r.mu.Unlock()
		return NodeInfo{}, ErrUnknownNode
	}
	info := r.shards[shard]
	node := info.nodes[nodeID]
	node.LastHeartbeat = r.now()
	needsSync, back := false, node.State == Down
	if back {
		needsSync = r.admitLocked(info, node)
	}
	result := *node
	r.mu.Unlock()

	if back {
		r.logger.Info(fmt.Sprintf("node %s is back after being marked DOWN", nodeID))
	}
	if needsSync {
		r.onNeedsSync(nodeID)
	}
	return result, nil
}

// Primary is the shard's primary if it is UP, else nil.
func (r *Registry) Primary(shard int) *NodeInfo {
	r.mu.Lock()
	defer r.mu.Unlock()
	info := r.shards[shard]
	if node := info.nodes[info.primary]; node != nil && node.State == Up {
		copied := *node
		return &copied
	}
	return nil
}

// Replicas are the nodes besides the primary that must receive every write:
// UP replicas, and SYNCING ones too, since a node catching up must not miss
// writes that arrive during its sync. DOWN nodes are skipped.
func (r *Registry) Replicas(shard int) []NodeInfo {
	r.mu.Lock()
	defer r.mu.Unlock()
	info := r.shards[shard]
	var out []NodeInfo
	for _, id := range sortedNodeIDs(info) {
		node := info.nodes[id]
		if id != info.primary && (node.State == Up || node.State == Syncing) {
			out = append(out, *node)
		}
	}
	return out
}

// Readable are the nodes allowed to serve reads, best first: the UP primary,
// then UP replicas in the in-sync set. SYNCING and DOWN nodes never serve reads.
func (r *Registry) Readable(shard int) []NodeInfo {
	r.mu.Lock()
	defer r.mu.Unlock()
	info := r.shards[shard]
	ids := sortedKeys(info.inSync)
	sort.SliceStable(ids, func(i, j int) bool { return ids[i] == info.primary && ids[j] != info.primary })
	var out []NodeInfo
	for _, id := range ids {
		if node := info.nodes[id]; node.State == Up {
			out = append(out, *node)
		}
	}
	return out
}

// Node returns a copy of one node, or nil.
func (r *Registry) Node(nodeID string) *NodeInfo {
	r.mu.Lock()
	defer r.mu.Unlock()
	shard, ok := r.shardOf[nodeID]
	if !ok {
		return nil
	}
	copied := *r.shards[shard].nodes[nodeID]
	return &copied
}

// Syncing lists every node currently SYNCING.
func (r *Registry) Syncing() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for _, info := range r.shards {
		for _, id := range sortedNodeIDs(info) {
			if info.nodes[id].State == Syncing {
				out = append(out, id)
			}
		}
	}
	return out
}

// MarkInSync makes a SYNCING node that finished its final pass an UP replica
// in the in-sync set, able to serve reads and to be promoted. The caller must
// hold the shard's lock, so no write can be in flight.
func (r *Registry) MarkInSync(nodeID string) bool {
	r.mu.Lock()
	shard, ok := r.shardOf[nodeID]
	if !ok {
		r.mu.Unlock()
		return false
	}
	info := r.shards[shard]
	node := info.nodes[nodeID]
	if node.State != Syncing {
		r.mu.Unlock()
		return false
	}
	node.State, node.Role = Up, RoleReplica
	info.inSync[nodeID] = true
	r.mu.Unlock()
	r.logger.Info(fmt.Sprintf("node %s is in sync and UP as a replica of shard %d", nodeID, shard))
	return true
}

// MarkDown marks a node DOWN and reports whether it changed anything. Callers
// that serve data must hold the shard's lock.
func (r *Registry) MarkDown(nodeID, reason string) bool {
	r.mu.Lock()
	changed, shard, primary := r.markDownLocked(nodeID)
	r.mu.Unlock()
	if changed {
		r.logMarkedDown(nodeID, reason, shard, primary)
	}
	return changed
}

// markDownLocked needs r.mu held. The node leaves the in-sync set unless it is
// the last member: then it still holds every acknowledged write, so the shard
// waits (503) for it rather than promote a node that may lack writes. If it
// was the primary, an in-sync UP node takes over.
func (r *Registry) markDownLocked(nodeID string) (changed bool, shard int, primary string) {
	shard, ok := r.shardOf[nodeID]
	if !ok {
		return false, 0, ""
	}
	info := r.shards[shard]
	node := info.nodes[nodeID]
	if node.State == Down {
		return false, shard, info.primary
	}
	node.State = Down
	if info.inSync[nodeID] && len(info.inSync) > 1 {
		delete(info.inSync, nodeID)
	}
	if info.primary == nodeID {
		if successor := r.pickPrimaryLocked(info); successor != "" {
			info.primary = successor
			node.Role = RoleReplica
		}
	}
	return true, shard, info.primary
}

func (r *Registry) logMarkedDown(nodeID, reason string, shard int, primary string) {
	shown := primary
	if shown == "" {
		shown = "None"
	}
	r.logger.Warn(fmt.Sprintf("node %s marked DOWN (%s); shard %d primary is %s", nodeID, reason, shard, shown))
}

// Stale lists every node not yet DOWN that has been silent for longer than
// timeout.
func (r *Registry) Stale(timeout time.Duration) []StaleNode {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.now()
	var out []StaleNode
	for _, info := range r.shards {
		for _, id := range sortedNodeIDs(info) {
			node := info.nodes[id]
			if node.State != Down && now.Sub(node.LastHeartbeat) > timeout {
				out = append(out, StaleNode{NodeID: id, Shard: info.shard})
			}
		}
	}
	return out
}

// MarkDownIfStale is MarkDown, but only if the node is still silent: a
// heartbeat may have arrived while the caller waited for the shard's lock.
func (r *Registry) MarkDownIfStale(nodeID string, timeout time.Duration) bool {
	r.mu.Lock()
	shard, ok := r.shardOf[nodeID]
	if !ok || r.now().Sub(r.shards[shard].nodes[nodeID].LastHeartbeat) <= timeout {
		r.mu.Unlock()
		return false
	}
	changed, shard, primary := r.markDownLocked(nodeID)
	r.mu.Unlock()
	if changed {
		r.logMarkedDown(nodeID, fmt.Sprintf("no heartbeat for %.1fs", timeout.Seconds()), shard, primary)
	}
	return changed
}

// Snapshot copies every shard, for GET /cluster.
func (r *Registry) Snapshot() []ShardView {
	r.mu.Lock()
	defer r.mu.Unlock()
	views := make([]ShardView, 0, len(r.shards))
	for _, info := range r.shards {
		view := ShardView{Shard: info.shard, Primary: info.primary, InSync: sortedKeys(info.inSync)}
		for _, id := range sortedNodeIDs(info) {
			view.Nodes = append(view.Nodes, *info.nodes[id])
		}
		views = append(views, view)
	}
	return views
}

// admitLocked applies the admission rule and reports whether the node needs a
// sync. Needs r.mu held.
func (r *Registry) admitLocked(info *shardInfo, node *NodeInfo) bool {
	othersInSync := false
	for id := range info.inSync {
		if id != node.NodeID {
			othersInSync = true
		}
	}
	if !othersInSync {
		info.inSync = map[string]bool{node.NodeID: true}
		info.primary = node.NodeID
		node.State, node.Role = Up, RolePrimary
		for id, other := range info.nodes {
			if id != node.NodeID {
				other.Role = RoleReplica
			}
		}
		return false
	}
	delete(info.inSync, node.NodeID)
	node.State, node.Role = Syncing, RoleReplica
	if info.primary == "" || info.primary == node.NodeID {
		info.primary = r.pickPrimaryLocked(info)
	}
	return true
}

// pickPrimaryLocked promotes the first UP node of the in-sync set, by id.
func (r *Registry) pickPrimaryLocked(info *shardInfo) string {
	for _, id := range sortedKeys(info.inSync) {
		if candidate := info.nodes[id]; candidate.State == Up {
			candidate.Role = RolePrimary
			return id
		}
	}
	return ""
}

func sortedKeys(set map[string]bool) []string {
	out := make([]string, 0, len(set))
	for id := range set {
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}

func sortedNodeIDs(info *shardInfo) []string {
	out := make([]string, 0, len(info.nodes))
	for id := range info.nodes {
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}
