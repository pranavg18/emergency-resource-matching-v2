package coordinator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	"github.com/pranavg18/emergency-resource-matching-v2/internal/contract"
	"github.com/pranavg18/emergency-resource-matching-v2/internal/httpx"
)

// Router sends each storage operation to the shard that owns its key. Callers
// never learn a shard number or a node address. A write goes to the shard's
// primary and then its replicas under the shard's lock.
type Router struct {
	Metrics *Metrics // may be nil
	// Confirm returns nil if this coordinator still led when it was called. No
	// read is answered without it, and no write refused. A write that is done
	// needs none: it is on every in-sync node, and they refuse a coordinator
	// that has been replaced.
	Confirm func() error

	registry *Registry
	nodes    *Nodes
	logger   *slog.Logger
	locks    []sync.Mutex
	writes   []progress // by shard, like locks
	started  time.Time
}

// NewRouter returns a router with one lock per shard.
func NewRouter(registry *Registry, nodes *Nodes, logger *slog.Logger) *Router {
	return &Router{registry: registry, nodes: nodes, logger: logger, started: time.Now(),
		Confirm: func() error { return nil }, locks: make([]sync.Mutex, registry.ShardCount()),
		writes: make([]progress, registry.ShardCount())}
}

// settling is how long a new leader lets calls wait for the storage nodes.
// Those it could not tell about itself come back with their next heartbeat.
const settling = 2500 * time.Millisecond

// settle waits until a shard that has data also has a primary, but only right
// after a change of leader. Without it, the first calls would fail although the
// nodes are milliseconds away from registering again.
func (rt *Router) settle(shard int) {
	for rt.registry.Expected(shard) && time.Since(rt.started) < settling {
		time.Sleep(5 * time.Millisecond)
	}
}

// confirm starts asking whether this coordinator still leads, and returns a
// function that waits for the answer. The read itself goes on meanwhile.
func (rt *Router) confirm() func() error {
	answer := make(chan error, 1)
	go func() { answer <- rt.Confirm() }()
	return func() error { return <-answer }
}

// ShardLock is the shard's write lock. It is not re-entrant: code holding it
// must not call anything that takes it again.
func (rt *Router) ShardLock(shard int) *sync.Mutex { return &rt.locks[shard] }

func unavailable(shard int, why string) *httpx.Error {
	return httpx.NewError(http.StatusServiceUnavailable, "STORAGE_UNAVAILABLE", "shard %d is unavailable: %s", shard, why)
}

func shardOf(key string) int { return contract.ShardFor(key, contract.ShardCount) }

// WriteResult is the reply to PUT /data/{key}.
type WriteResult struct {
	Key       string `json:"key"`
	Version   int64  `json:"version"`
	UpdatedAt string `json:"updated_at"`
}

// DeleteResult is the reply to DELETE /data/{key}.
type DeleteResult struct {
	Key       string `json:"key"`
	Version   int64  `json:"version"`
	Deleted   bool   `json:"deleted"`
	UpdatedAt string `json:"updated_at"`
}

type replicaRow struct {
	Value     string `json:"value"`
	Version   int64  `json:"version"`
	Deleted   bool   `json:"deleted"`
	UpdatedAt string `json:"updated_at"`
}

// written reads the version and timestamp a primary assigned to a write.
func written(reply nodeReply) (int64, string, error) {
	var version int64
	var updatedAt string
	if json.Unmarshal(reply.Body["version"], &version) != nil || json.Unmarshal(reply.Body["updated_at"], &updatedAt) != nil {
		return 0, "", fmt.Errorf("primary's reply lacks version or updated_at: %.200s", reply.Raw)
	}
	return version, updatedAt, nil
}

// Put writes value on the primary, then on every replica, holding the shard
// lock throughout. The value is forwarded as the same string it arrived as.
func (rt *Router) Put(ctx context.Context, key, value string, ifVersion *int64) (WriteResult, error) {
	shard := shardOf(key)
	result, err := rt.put(ctx, shard, key, value, ifVersion)
	return result, rt.certain(ctx, shard, err)
}

func (rt *Router) put(ctx context.Context, shard int, key, value string, ifVersion *int64) (result WriteResult, err error) {
	body := map[string]any{"value": value}
	if ifVersion != nil {
		body["if_version"] = *ifVersion
	}
	rt.settle(shard)
	lock := rt.ShardLock(shard)
	lock.Lock()
	defer lock.Unlock()
	end := rt.writes[shard].begin(key)
	defer func() { end(err) }()
	reply, writer, err := rt.onPrimaryLocked(ctx, shard, http.MethodPut, "/internal/data/"+key, nil, body)
	if err != nil {
		return WriteResult{}, err
	}
	version, updatedAt, err := written(reply)
	if err != nil {
		return WriteResult{}, err
	}
	if err := rt.replicateLocked(ctx, shard, writer, key, replicaRow{Value: value, Version: version, UpdatedAt: updatedAt}); err != nil {
		return WriteResult{}, err
	}
	return WriteResult{Key: key, Version: version, UpdatedAt: updatedAt}, nil
}

// Delete leaves a tombstone on the primary, then on every replica.
func (rt *Router) Delete(ctx context.Context, key string, ifVersion *int64) (DeleteResult, error) {
	shard := shardOf(key)
	result, err := rt.delete(ctx, shard, key, ifVersion)
	return result, rt.certain(ctx, shard, err)
}

func (rt *Router) delete(ctx context.Context, shard int, key string, ifVersion *int64) (result DeleteResult, err error) {
	var query url.Values
	if ifVersion != nil {
		query = url.Values{"if_version": {strconv.FormatInt(*ifVersion, 10)}}
	}
	rt.settle(shard)
	lock := rt.ShardLock(shard)
	lock.Lock()
	defer lock.Unlock()
	end := rt.writes[shard].begin(key)
	defer func() { end(err) }()
	reply, writer, err := rt.onPrimaryLocked(ctx, shard, http.MethodDelete, "/internal/data/"+key, query, nil)
	if err != nil {
		return DeleteResult{}, err
	}
	version, updatedAt, err := written(reply)
	if err != nil {
		return DeleteResult{}, err
	}
	if err := rt.replicateLocked(ctx, shard, writer, key, replicaRow{Version: version, Deleted: true, UpdatedAt: updatedAt}); err != nil {
		return DeleteResult{}, err
	}
	return DeleteResult{Key: key, Version: version, Deleted: true, UpdatedAt: updatedAt}, nil
}

// onPrimaryLocked runs a write on the shard's primary, and also returns the id
// of the node that took it. The caller holds the shard lock.
//
// If the primary does not answer, it is marked DOWN, which promotes an
// in-sync replica when there is one, and the write is retried once on that
// new primary. So a write in flight while the primary dies still succeeds
// instead of returning 503. The replica had every acknowledged write, so
// applying this one there (with the same if_version) is safe. If the old
// primary did commit it before dying, recovery sync replaces its copy with
// the new primary's when it returns.
//
// This is the step the Python coordinator ran under a re-entrant lock. The
// promotion happens inside Registry.MarkDown under the registry's own mutex,
// so the shard lock is never taken twice.
func (rt *Router) onPrimaryLocked(ctx context.Context, shard int, method, path string, query url.Values,
	body any) (reply nodeReply, writer string, err error) {
	primary := rt.registry.Primary(shard)
	if primary == nil {
		// Perhaps only for this coordinator: the nodes may have a new one.
		if err := rt.Confirm(); err != nil {
			return nodeReply{}, "", err
		}
		return nodeReply{}, "", unavailable(shard, "no primary is up")
	}
	reply, err = rt.nodes.call(ctx, method, *primary, path, query, body, NodeCallTimeout)
	writer = primary.NodeID
	if errors.Is(err, errReplaced) {
		return nodeReply{}, "", errNotLeader // nothing was changed
	}
	var down *Unreachable
	if errors.As(err, &down) {
		rt.registry.MarkDown(primary.NodeID, "primary call failed: "+down.Reason)
		successor := rt.registry.Primary(shard)
		if successor == nil || successor.NodeID == primary.NodeID {
			return nodeReply{}, "", unavailable(shard, fmt.Sprintf("primary %s did not answer", primary.NodeID))
		}
		httpx.Logger(ctx).Warn(fmt.Sprintf("primary %s failed mid-write; retrying on %s", primary.NodeID, successor.NodeID))
		writer = successor.NodeID
		reply, err = rt.nodes.call(ctx, method, *successor, path, query, body, NodeCallTimeout)
		if errors.As(err, &down) {
			rt.registry.MarkDown(successor.NodeID, "primary call failed: "+down.Reason)
			return nodeReply{}, "", unavailable(shard, "primary and its successor did not answer")
		}
	}
	if err != nil {
		return nodeReply{}, "", err
	}
	if reply.Status != http.StatusOK {
		return nodeReply{}, "", relay(reply)
	}
	return reply, writer, nil
}

// replicateLocked copies the row writer took to every other live node, and
// returns nil if the write may be acknowledged. The caller holds the shard
// lock, so two writes to one key reach a replica in the order they reached the
// primary. A replica that fails goes DOWN at once and must sync before it can
// serve reads again; the write stands without it.
//
// A node may restart and register again while the write runs, which can change
// the primary and the in-sync set. So Registry.Acknowledge checks at the end
// what acknowledging a write promises: every in-sync node has it, and it also
// survives a coordinator restart.
func (rt *Router) replicateLocked(ctx context.Context, shard int, writer, key string, row replicaRow) error {
	holders := map[string]bool{writer: true}
	for _, replica := range rt.registry.Others(shard, writer) {
		reply, err := rt.nodes.call(ctx, http.MethodPut, replica, "/internal/replica/"+key, nil, row, NodeCallTimeout)
		if errors.Is(err, errReplaced) {
			return err // the new coordinator decides what becomes of this write
		}
		if err == nil && reply.Status != http.StatusOK {
			err = fmt.Errorf("replica write answered %d: %.200s", reply.Status, reply.Raw)
		}
		if err != nil {
			rt.registry.MarkDown(replica.NodeID, "replica write failed: "+err.Error())
			continue
		}
		holders[replica.NodeID] = true
	}
	err := rt.registry.Acknowledge(shard, holders)
	if errors.Is(err, errNodesChanged) {
		return unavailable(shard, "its nodes changed during the write")
	}
	if err != nil {
		httpx.Logger(ctx).Error("write not acknowledged", "exc", err.Error())
		return unavailable(shard, "cannot save which nodes hold every write")
	}
	return nil
}

// readFailed marks a node DOWN after a failed read. It takes the shard lock,
// so a role change never lands in the middle of a write; no read path holds
// that lock already.
func (rt *Router) readFailed(shard int, node NodeInfo, err error) {
	lock := rt.ShardLock(shard)
	lock.Lock()
	defer lock.Unlock()
	rt.registry.MarkDown(node.NodeID, "read failed: "+err.Error())
}

// Get reads from the primary, then the in-sync replicas. The node's envelope
// is returned byte for byte.
func (rt *Router) Get(ctx context.Context, key string) (json.RawMessage, error) {
	shard := shardOf(key)
	rt.settle(shard)
	var envelope json.RawMessage
	err := rt.lasting(ctx, shard, func(written string) bool { return written == key }, func() (err error) {
		envelope, err = rt.get(ctx, shard, key)
		return err
	})
	if err != nil {
		return nil, err
	}
	return envelope, nil
}

func (rt *Router) get(ctx context.Context, shard int, key string) (json.RawMessage, error) {
	for _, node := range rt.registry.Readable(shard) {
		reply, err := rt.nodes.call(ctx, http.MethodGet, node, "/internal/data/"+key, nil, nil, NodeCallTimeout)
		if errors.Is(err, errReplaced) {
			return nil, errNotLeader
		}
		if err != nil {
			rt.readFailed(shard, node, err)
			continue
		}
		if reply.Status == http.StatusOK {
			return reply.Raw, nil
		}
		return nil, relay(reply)
	}
	return nil, unavailable(shard, "no readable node is up")
}
