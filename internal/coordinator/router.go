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
// primary and then its replicas under the shard's lock; a scan asks every
// shard in parallel and fails as a whole (503) if any shard cannot answer,
// rather than return a silently partial list.
type Router struct {
	Metrics *Metrics // may be nil

	registry *Registry
	client   *http.Client
	logger   *slog.Logger
	locks    []sync.Mutex
}

// NewRouter returns a router with one lock per shard.
func NewRouter(registry *Registry, client *http.Client, logger *slog.Logger) *Router {
	return &Router{registry: registry, client: client, logger: logger,
		locks: make([]sync.Mutex, registry.ShardCount())}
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
	body := map[string]any{"value": value}
	if ifVersion != nil {
		body["if_version"] = *ifVersion
	}
	lock := rt.ShardLock(shard)
	lock.Lock()
	defer lock.Unlock()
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
	var query url.Values
	if ifVersion != nil {
		query = url.Values{"if_version": {strconv.FormatInt(*ifVersion, 10)}}
	}
	lock := rt.ShardLock(shard)
	lock.Lock()
	defer lock.Unlock()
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
		return nodeReply{}, "", unavailable(shard, "no primary is up")
	}
	reply, err = callNode(ctx, rt.client, method, primary.URL, path, query, body, NodeCallTimeout)
	writer = primary.NodeID
	var down *Unreachable
	if errors.As(err, &down) {
		rt.registry.MarkDown(primary.NodeID, "primary call failed: "+down.Reason)
		successor := rt.registry.Primary(shard)
		if successor == nil || successor.NodeID == primary.NodeID {
			return nodeReply{}, "", unavailable(shard, fmt.Sprintf("primary %s did not answer", primary.NodeID))
		}
		httpx.Logger(ctx).Warn(fmt.Sprintf("primary %s failed mid-write; retrying on %s", primary.NodeID, successor.NodeID))
		writer = successor.NodeID
		reply, err = callNode(ctx, rt.client, method, successor.URL, path, query, body, NodeCallTimeout)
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
		reply, err := callNode(ctx, rt.client, http.MethodPut, replica.URL, "/internal/replica/"+key, nil, row, NodeCallTimeout)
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
	for _, node := range rt.registry.Readable(shard) {
		reply, err := callNode(ctx, rt.client, http.MethodGet, node.URL, "/internal/data/"+key, nil, nil, NodeCallTimeout)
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

// ScanResult is the reply to GET /data.
type ScanResult struct {
	Count   int               `json:"count"`
	Records []json.RawMessage `json:"records"`
}

// Scan asks one readable node of every shard, in parallel, for the live
// records under prefix, then keeps those that pass filters.
func (rt *Router) Scan(ctx context.Context, prefix string, filters map[string]string) (ScanResult, error) {
	started := time.Now()
	n := rt.registry.ShardCount()
	results := make([][]json.RawMessage, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for shard := 0; shard < n; shard++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[shard], errs[shard] = rt.scanShard(ctx, shard, prefix)
		}()
	}
	wg.Wait()
	result, read := ScanResult{Records: []json.RawMessage{}}, 0
	for shard := 0; shard < n; shard++ {
		if errs[shard] != nil {
			return ScanResult{}, errs[shard]
		}
		read += len(results[shard])
		for _, record := range results[shard] {
			if matches(record, filters) {
				result.Records = append(result.Records, record)
			}
		}
	}
	result.Count = len(result.Records)
	rt.Metrics.scanned(prefix, read, time.Since(started))
	return result, nil
}

func (rt *Router) scanShard(ctx context.Context, shard int, prefix string) ([]json.RawMessage, error) {
	for _, node := range rt.registry.Readable(shard) {
		reply, err := callNode(ctx, rt.client, http.MethodGet, node.URL, "/internal/data",
			url.Values{"prefix": {prefix}}, nil, NodeCallTimeout)
		if err != nil {
			rt.readFailed(shard, node, err)
			continue
		}
		var records []json.RawMessage
		if reply.Status == http.StatusOK && json.Unmarshal(reply.Body["records"], &records) == nil && records != nil {
			return records, nil
		}
	}
	return nil, unavailable(shard, "no readable node is up")
}

// matches reports whether a record passes the scan filters: its value must
// parse as a standard JSON object whose top-level fields are strings equal to
// the filters. encoding/json refuses NaN and Infinity, as the contract asks.
func matches(record json.RawMessage, filters map[string]string) bool {
	if len(filters) == 0 {
		return true
	}
	var envelope struct {
		Value string `json:"value"`
	}
	if json.Unmarshal(record, &envelope) != nil {
		return false
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal([]byte(envelope.Value), &fields) != nil || fields == nil {
		return false
	}
	for name, want := range filters {
		raw, ok := fields[name]
		if !ok || len(raw) == 0 || raw[0] != '"' {
			return false
		}
		var got string
		if json.Unmarshal(raw, &got) != nil || got != want {
			return false
		}
	}
	return true
}
