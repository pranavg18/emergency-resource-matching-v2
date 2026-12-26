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
	"maps"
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

// OlderCopy is a registration with a database that has counted fewer changes
// than are known of it.
type OlderCopy struct{ Writes, Least int64 }

func (e *OlderCopy) Error() string {
	return fmt.Sprintf("an older copy of its disk: %d changes, but it had at least %d", e.Writes, e.Least)
}

// NodeInfo is one storage node as the coordinator sees it.
type NodeInfo struct {
	NodeID        string
	Shard         int
	URL           string
	State         string
	Role          string
	StoreID       string // identifies the node's database; "" if it did not say
	MaxVersion    int64
	Writes        int64     // changes its database has seen at least, 0 if it does not count them
	LastHeartbeat time.Time // also carries Go's monotonic reading, used for timeouts
	Downs         int       // times it was marked DOWN
}

type shardInfo struct {
	shard   int
	primary string            // "" when the shard has none
	inSync  map[string]string // member node id -> the store id it is in sync with
	nodes   map[string]*NodeInfo

	// provisional: an empty node leads because no in-sync set was saved, and
	// nothing has been acknowledged since. Normal for a new shard, but after a
	// reset another node may still have data, so that node takes over.
	provisional bool

	lastPrimary string // the last node that led, even if none does now
	failovers   int    // times another node took over from it
}

// lead makes nodeID the primary; "" leaves the shard without one.
func (s *shardInfo) lead(nodeID string) {
	s.primary = nodeID
	if nodeID == "" {
		return
	}
	if s.lastPrimary != "" && s.lastPrimary != nodeID {
		s.failovers++
	}
	s.lastPrimary = nodeID
}

// holds reports whether node is in the in-sync set with the database that
// earned it its place. A node that lost its disk comes back under the same
// name with another one, and holds nothing.
func (s *shardInfo) holds(node *NodeInfo) bool {
	storeID, member := s.inSync[node.NodeID]
	return member && (storeID == "" || storeID == node.StoreID)
}

// ShardView is a copy of one shard's state, safe to read without the lock.
type ShardView struct {
	Shard     int
	Primary   string
	InSync    []string   // sorted
	Nodes     []NodeInfo // sorted by node id
	Failovers int
}

// StaleNode is a node that has been silent longer than the timeout.
type StaleNode struct {
	NodeID string
	Shard  int
}

// Registry holds membership in memory, for as long as this coordinator leads.
// Under a new leader the nodes register again, and the in-sync sets come from
// the group's saved state: see Restore and Persist.
//
// A shard's in-sync set is the nodes that hold every acknowledged write.
// Admission rule, applied when a node registers and when a node marked DOWN
// heartbeats again:
//
//   - A shard with no in-sync set yet: the node becomes primary, UP. If its
//     database is empty that is provisional: until the first acknowledged
//     write, a node that has data takes over when it registers.
//   - A member of the set, with the database it had then, while no other
//     member is UP: it holds every acknowledged write, so it becomes primary,
//     UP. It is now the only member, since the others miss whatever it accepts
//     from here on.
//   - Otherwise another node has writes this one may lack. It becomes a
//     SYNCING replica, leaves the in-sync set, and a sync is requested. If it
//     was the primary, an in-sync UP node takes over. If no member is UP, the
//     shard waits (503) for one rather than lose writes. That includes a sole
//     member that lost its database: it stays in the set, since only a person
//     can decide to go on without the writes it had.
type Registry struct {
	mu          sync.Mutex
	shards      []*shardInfo
	shardOf     map[string]int
	onNeedsSync func(nodeID string) // called without the lock held
	logger      *slog.Logger
	now         func() time.Time

	generation int64
	urls       map[string]string // where each node was last, also those not back yet

	save    func(SavedState) error // nil in tests that need no other coordinator
	saveMu  sync.Mutex             // held across a save; taken before mu
	changes int64                  // counts changes to what is saved
	saved   int64                  // the value of changes the last save covered
	last    SavedState             // as saved last
}

// NewRegistry returns an empty registry for shardCount shards.
func NewRegistry(shardCount int, onNeedsSync func(string), logger *slog.Logger) *Registry {
	r := &Registry{shardOf: map[string]int{}, urls: map[string]string{}, onNeedsSync: onNeedsSync, logger: logger, now: time.Now}
	for s := 0; s < shardCount; s++ {
		r.shards = append(r.shards, &shardInfo{shard: s, inSync: map[string]string{}, nodes: map[string]*NodeInfo{}})
	}
	if r.onNeedsSync == nil {
		r.onNeedsSync = func(string) {}
	}
	return r
}

// Restore starts from the group's saved state, and from then on Persist saves
// changes to it. Call it before the registry is used.
func (r *Registry) Restore(state SavedState, save func(SavedState) error) {
	r.generation = state.Generation
	for shard, ids := range state.InSync {
		for _, id := range ids {
			r.shards[shard].inSync[id] = state.Stores[id]
		}
	}
	maps.Copy(r.urls, state.URLs)
	r.last, r.save = state.clone(), save
}

// Generation is this coordinator's, set by Restore.
func (r *Registry) Generation() int64 { return r.generation }

// Persist returns once the saved in-sync sets are as current as those in
// memory; it saves only if they changed.
//
// Acknowledge calls it before a write is acknowledged. A node that missed the
// write has left the set in memory by then, so the saved set never holds a node
// that lacks an acknowledged write, and under a new coordinator any member may
// lead. A saved set that is too small is safe: the missing node syncs.
func (r *Registry) Persist() error {
	return r.saveUnless(func() bool { return r.saved == r.changes })
}

// saveUnless saves the state unless current, called with r.mu held, finds that
// nothing has changed.
func (r *Registry) saveUnless(current func() bool) error {
	unchanged := func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return r.save == nil || current()
	}
	if unchanged() {
		return nil
	}
	r.saveMu.Lock()
	defer r.saveMu.Unlock()
	if unchanged() { // another caller saved it while we waited
		return nil
	}
	r.mu.Lock()
	changes := r.changes
	state := SavedState{Generation: r.generation, InSync: make([][]string, len(r.shards)), Stores: map[string]string{},
		URLs: maps.Clone(r.urls), Writes: map[string]int64{}}
	for i, info := range r.shards {
		if info.provisional {
			state.InSync[i] = []string{} // still open to a node that has data
			continue
		}
		state.InSync[i] = sortedKeys(info.inSync)
		for id, storeID := range info.inSync {
			if storeID != "" {
				state.Stores[id], state.Writes[id] = storeID, r.leastWritesLocked(info, id, storeID)
			}
		}
	}
	r.mu.Unlock()
	if err := r.save(state); err != nil {
		return fmt.Errorf("saving the in-sync sets: %w", err)
	}
	r.mu.Lock()
	r.saved, r.last = changes, state
	r.mu.Unlock()
	return nil
}

// ShardCount is the number of shards.
func (r *Registry) ShardCount() int { return len(r.shards) }

// Registration is what a node says about itself.
type Registration struct {
	NodeID     string
	Shard      int
	URL        string
	StoreID    string // "" if the node does not send one
	MaxVersion int64  // 0 if its database is empty
	Writes     int64  // changes its database has seen
	Counts     bool   // false if it runs a version that does not count them
}

// Register records a node (new, or re-registering after its own restart or
// the coordinator's) and applies the admission rule.
func (r *Registry) Register(reg Registration) (NodeInfo, error) {
	nodeID, shard := reg.NodeID, reg.Shard
	r.mu.Lock()
	if known, ok := r.shardOf[nodeID]; ok && known != shard {
		r.mu.Unlock()
		return NodeInfo{}, &RegistryError{fmt.Sprintf("%s is registered for shard %d, not %d", nodeID, known, shard)}
	}
	info := r.shards[shard]
	if least := r.leastWritesLocked(info, nodeID, reg.StoreID); reg.Counts && reg.Writes < least {
		r.mu.Unlock()
		err := &OlderCopy{reg.Writes, least}
		r.logger.Error(fmt.Sprintf("node %s came back with %v", nodeID, err))
		return NodeInfo{}, err
	}
	node := info.nodes[nodeID]
	if node == nil {
		node = &NodeInfo{NodeID: nodeID, Shard: shard, State: Syncing, Role: RoleReplica}
		info.nodes[nodeID] = node
	}
	node.URL, node.StoreID, node.MaxVersion, node.Writes = reg.URL, reg.StoreID, reg.MaxVersion, reg.Writes
	if r.urls[nodeID] != reg.URL {
		r.urls[nodeID] = reg.URL
		r.changes++
	}
	node.LastHeartbeat = r.now()
	r.shardOf[nodeID] = shard
	if info.provisional && reg.MaxVersion > 0 {
		r.stepDownLocked(info)
	}
	unproven := len(info.inSync) == 0 && reg.MaxVersion > 0
	info.provisional = info.provisional || len(info.inSync) == 0 && reg.MaxVersion == 0
	_, member := info.inSync[nodeID]
	lostData := member && !info.holds(node)
	needsSync := r.admitLocked(info, node)
	result, primary, members := *node, info.primary, sortedKeys(info.inSync)
	r.mu.Unlock()

	r.logger.Info(fmt.Sprintf("node %s registered for shard %d: %s %s", nodeID, shard, result.State, result.Role))
	if unproven {
		r.logger.Warn(fmt.Sprintf("shard %d has no saved in-sync set: trusting the data on %s, the first node that has any", shard, nodeID))
	}
	if lostData {
		r.logger.Error(fmt.Sprintf("node %s came back with another database: the data it held for shard %d is gone", nodeID, shard))
	}
	if lostData && len(members) == 1 && members[0] == nodeID { // no other node was in sync
		r.logger.Error(fmt.Sprintf("shard %d is unavailable: only %s had its newest writes. Bring back its old disk, "+
			"or reset the coordinator to accept an older copy (see the README)", shard, nodeID))
	} else if primary == "" {
		r.logger.Warn(fmt.Sprintf("shard %d is unavailable until one of %v returns: %s may lack acknowledged writes", shard, members, nodeID))
	}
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

// Expected reports whether the shard has data but no primary: right after a
// change of leader, until the first of its in-sync nodes is back.
func (r *Registry) Expected(shard int) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	info := r.shards[shard]
	node := info.nodes[info.primary]
	return len(info.inSync) > 0 && (node == nil || node.State != Up)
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

// Others are the shard's nodes that must receive a write nodeID has taken: UP
// ones, and SYNCING ones too, since a node catching up must not miss writes
// that arrive during its sync. DOWN nodes are skipped.
func (r *Registry) Others(shard int, nodeID string) []NodeInfo {
	r.mu.Lock()
	defer r.mu.Unlock()
	info := r.shards[shard]
	var out []NodeInfo
	for _, id := range sortedNodeIDs(info) {
		node := info.nodes[id]
		if id != nodeID && (node.State == Up || node.State == Syncing) {
			out = append(out, *node)
		}
	}
	return out
}

// errNodesChanged means a write is not on every in-sync node, because a node
// came back or lost its place while the write ran.
var errNodesChanged = errors.New("not every in-sync node has the write")

// Acknowledge returns nil if a write that the nodes in holders have may be
// acknowledged: every in-sync node has it, and the sets on disk name no node
// that lacks it.
func (r *Registry) Acknowledge(shard int, holders map[string]bool) error {
	r.mu.Lock()
	info := r.shards[shard]
	for id := range info.inSync {
		if !holders[id] {
			r.mu.Unlock()
			return errNodesChanged
		}
	}
	if info.provisional { // from here on the shard has data to protect
		info.provisional = false
		r.changes++
	}
	r.mu.Unlock()
	return r.Persist()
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
		if node := info.nodes[id]; node != nil && node.State == Up {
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
// in the in-sync set, able to serve reads and to be promoted. storeID is the
// database the pass filled; the node may have come back with another since.
// The caller must hold the shard's lock, so no write can be in flight.
func (r *Registry) MarkInSync(nodeID, storeID string) bool {
	r.mu.Lock()
	shard, ok := r.shardOf[nodeID]
	if !ok {
		r.mu.Unlock()
		return false
	}
	info := r.shards[shard]
	node := info.nodes[nodeID]
	if node.State != Syncing || node.StoreID != storeID {
		r.mu.Unlock()
		return false
	}
	node.State, node.Role = Up, RoleReplica
	info.inSync[nodeID] = storeID
	r.changes++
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
	node.Downs++
	if _, member := info.inSync[nodeID]; member && len(info.inSync) > 1 {
		delete(info.inSync, nodeID)
		r.changes++
	}
	if info.primary == nodeID {
		if successor := r.pickPrimaryLocked(info); successor != "" {
			info.lead(successor)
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

// Snapshot copies every shard, for GET /cluster and GET /metrics.
func (r *Registry) Snapshot() []ShardView {
	r.mu.Lock()
	defer r.mu.Unlock()
	views := make([]ShardView, 0, len(r.shards))
	for _, info := range r.shards {
		view := ShardView{Shard: info.shard, Primary: info.primary, InSync: sortedKeys(info.inSync), Failovers: info.failovers}
		for _, id := range sortedNodeIDs(info) {
			view.Nodes = append(view.Nodes, *info.nodes[id])
		}
		views = append(views, view)
	}
	return views
}

// stepDownLocked ends a provisional lead: the shard is as if it had no
// in-sync set, and its UP nodes must sync. The failure detector asks for that
// on its next pass. Needs r.mu held.
func (r *Registry) stepDownLocked(info *shardInfo) {
	for _, node := range info.nodes {
		if node.State == Up {
			node.State, node.Role = Syncing, RoleReplica
		}
	}
	info.inSync, info.primary, info.provisional = map[string]string{}, "", false
	r.changes++
}

// admitLocked applies the admission rule and reports whether the node needs a
// sync. Needs r.mu held.
func (r *Registry) admitLocked(info *shardInfo, node *NodeInfo) bool {
	otherUp := false
	for id := range info.inSync {
		if other := info.nodes[id]; id != node.NodeID && other != nil && other.State == Up {
			otherUp = true
		}
	}
	if len(info.inSync) == 0 || info.holds(node) && !otherUp {
		info.inSync = map[string]string{node.NodeID: node.StoreID}
		r.changes++
		info.lead(node.NodeID)
		node.State, node.Role = Up, RolePrimary
		for id, other := range info.nodes {
			if id != node.NodeID {
				other.Role = RoleReplica
			}
		}
		return false
	}
	if _, member := info.inSync[node.NodeID]; member && len(info.inSync) > 1 {
		delete(info.inSync, node.NodeID)
		r.changes++
	}
	node.State, node.Role = Syncing, RoleReplica
	if info.primary == "" || info.primary == node.NodeID {
		info.lead(r.pickPrimaryLocked(info))
	}
	return true
}

// pickPrimaryLocked promotes the first UP node of the in-sync set, by id. A
// member restored from disk has no NodeInfo until it registers.
func (r *Registry) pickPrimaryLocked(info *shardInfo) string {
	for _, id := range sortedKeys(info.inSync) {
		if candidate := info.nodes[id]; candidate != nil && candidate.State == Up {
			candidate.Role = RolePrimary
			return id
		}
	}
	return ""
}

func sortedKeys(set map[string]string) []string {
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
