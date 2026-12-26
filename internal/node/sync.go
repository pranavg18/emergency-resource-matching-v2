package node

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/pranavg18/emergency-resource-matching-v2/internal/contract"
	"github.com/pranavg18/emergency-resource-matching-v2/internal/httpx"
	"github.com/pranavg18/emergency-resource-matching-v2/internal/store"
)

// SourceTimeout bounds each read from the sync source.
const SourceTimeout = 10 * time.Second

// Recovery sync makes this node a copy of a source node (the shard's
// primary). One pass compares the source's digest with ours and copies every
// row that differs: a different version, or the same version with different
// content (a primary can commit a write and die before replicating it, and
// its successor then reuses that version number). The coordinator runs two
// passes:
//
//  1. final=false while writes keep flowing, to copy the bulk. A row older
//     than ours is skipped, since a live replica write may have landed after
//     the source was read. Nothing is removed.
//  2. final=true while the coordinator holds the shard's write lock, so
//     nothing changes underneath. The copy is exact: rows are overwritten
//     whatever version was held, and rows the source lacks are removed. Those
//     were never acknowledged, so dropping them loses nothing.
//
// Fencing. When the coordinator's call times out, the pass keeps running (as
// it does in the Python node). A later pass could then finish, the node
// rejoin the in-sync set and take new writes, while the old pass still holds
// rows it read long ago. So every pass carries an epoch that the coordinator
// makes ever larger. A pass is accepted only if its epoch is the newest this
// node has seen, and each of its writes happens under the fence's lock after
// checking that it is still the newest. A superseded pass stops before it
// touches the store again. Epochs come from the coordinator's clock, so they
// are compared only between passes of the same coordinator generation.

// ErrSuperseded means a pass with a newer epoch has started.
var ErrSuperseded = errors.New("superseded")

// SyncFailed means the source could not be read.
type SyncFailed struct{ Reason string }

func (e *SyncFailed) Error() string { return e.Reason }

// Pass identifies one sync pass.
type Pass struct {
	Generation int64 // of the coordinator that asked for it
	Epoch      int64
}

func (p Pass) before(other Pass) bool {
	if p.Generation != other.Generation {
		return p.Generation < other.Generation
	}
	return p.Epoch < other.Epoch
}

// Fence tracks the newest sync pass this node has accepted.
type Fence struct {
	mu      sync.Mutex
	current Pass
}

// NewFence returns a fence that accepts any pass.
func NewFence() *Fence { return &Fence{current: Pass{Epoch: -1}} }

// Begin accepts a pass unless a newer one has been seen.
func (f *Fence) Begin(pass Pass) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if pass.before(f.current) {
		return fmt.Errorf("%w: epoch %d is older than %d", ErrSuperseded, pass.Epoch, f.current.Epoch)
	}
	f.current = pass
	return nil
}

// Check fails if pass is no longer the newest.
func (f *Fence) Check(pass Pass) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.checkLocked(pass)
}

func (f *Fence) checkLocked(pass Pass) error {
	if pass != f.current {
		return fmt.Errorf("%w: epoch %d was superseded by %d", ErrSuperseded, pass.Epoch, f.current.Epoch)
	}
	return nil
}

// Holding runs one store mutation only if pass is still the newest, holding
// the fence's lock for its whole duration.
func (f *Fence) Holding(pass Pass, mutate func() error) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.checkLocked(pass); err != nil {
		return err
	}
	return mutate()
}

// SyncResult is the reply to POST /internal/sync/run.
type SyncResult struct {
	Copied  int   `json:"copied"`
	Deleted int   `json:"deleted"`
	Final   bool  `json:"final"`
	Epoch   int64 `json:"epoch"`
}

// Syncer runs sync passes against one store.
type Syncer struct {
	Store  *store.Store
	Gate   *Gate
	Fence  *Fence
	Client *http.Client
}

// Source is the node to copy from. If it has another database by now, or an
// older copy, it may lack records, and a copy of it would wipe them here too.
// StoreID may be "" if unknown.
type Source struct {
	URL     string // no trailing slash
	StoreID string
	Writes  int64 // what that database has counted at least
}

func (s *Syncer) get(ctx context.Context, source Source, path string) (httpx.Reply, error) {
	rawURL, header := source.URL+path, http.Header{}
	if source.StoreID != "" {
		header.Set(contract.StoreHeader, source.StoreID)
		header.Set(contract.WritesHeader, strconv.FormatInt(source.Writes, 10))
	}
	reply, err := httpx.Call(ctx, s.Client, http.MethodGet, rawURL, header, nil, SourceTimeout)
	if err != nil {
		return reply, &SyncFailed{fmt.Sprintf("GET %s: %v", rawURL, err)}
	}
	if reply.Status >= 500 {
		return reply, &SyncFailed{fmt.Sprintf("GET %s: HTTP %d", rawURL, reply.Status)}
	}
	return reply, nil
}

// sameEntry reports whether a source digest entry equals ours.
func sameEntry(raw json.RawMessage, local store.DigestEntry, held bool) bool {
	if !held {
		return false
	}
	var pair []json.RawMessage
	if json.Unmarshal(raw, &pair) != nil || len(pair) != 2 {
		return false
	}
	var hash string
	if json.Unmarshal(pair[1], &hash) != nil {
		return false
	}
	return string(pair[0]) == strconv.FormatInt(local.Version, 10) && hash == local.Hash
}

// Run makes one pass from source.
func (s *Syncer) Run(ctx context.Context, source Source, final bool, pass Pass) (SyncResult, error) {
	result := SyncResult{Final: final, Epoch: pass.Epoch}
	if err := s.Gate.Admit(pass.Generation); err != nil {
		return result, err
	}
	if err := s.Fence.Begin(pass); err != nil {
		return result, err
	}
	// Each row is a change of its own, so a pass never holds up a new coordinator.
	change := func(mutate func() error) error {
		return s.Fence.Holding(pass, func() error { return s.Gate.Change(pass.Generation, mutate) })
	}
	reply, err := s.get(ctx, source, "/internal/sync/digest")
	if err != nil {
		return result, err
	}
	var digest struct {
		Entries map[string]json.RawMessage `json:"entries"`
	}
	if json.Unmarshal(reply.Body, &digest) != nil || digest.Entries == nil {
		return result, &SyncFailed{"source digest is not valid"}
	}
	local, err := s.Store.Digest()
	if err != nil {
		return result, err
	}

	keys := make([]string, 0, len(digest.Entries))
	for key := range digest.Entries {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		mine, held := local[key]
		if sameEntry(digest.Entries[key], mine, held) {
			continue
		}
		if err := s.Fence.Check(pass); err != nil { // stop early if a newer pass has started
			return result, err
		}
		reply, err := s.get(ctx, source, "/internal/data/"+url.PathEscape(key)+"?include_deleted=true")
		if err != nil {
			return result, err
		}
		if reply.Status == http.StatusNotFound {
			continue // rows are never removed on a primary, so there is nothing to copy
		}
		if reply.Status != http.StatusOK {
			return result, &SyncFailed{fmt.Sprintf("source answered %d for %s", reply.Status, key)}
		}
		var row store.Record
		if err := json.Unmarshal(reply.Body, &row); err != nil {
			return result, &SyncFailed{fmt.Sprintf("source row for %s is not valid", key)}
		}
		err = change(func() error {
			wrote, err := s.Store.Overwrite(row, final)
			if wrote {
				result.Copied++
			}
			return err
		})
		if err != nil {
			return result, err
		}
	}

	if final {
		for key := range local {
			if _, ok := digest.Entries[key]; ok {
				continue
			}
			if err := change(func() error { return s.Store.Remove(key) }); err != nil {
				return result, err
			}
			result.Deleted++
		}
	}
	httpx.Logger(ctx).Info(fmt.Sprintf("sync from %s (final=%t): copied %d, removed %d",
		source.URL, final, result.Copied, result.Deleted))
	return result, nil
}
