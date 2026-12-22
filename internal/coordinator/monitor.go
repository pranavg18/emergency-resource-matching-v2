package coordinator

import (
	"context"
	"fmt"
	"log/slog"
	"time"
)

// FailureDetector marks silent nodes DOWN and keeps syncs going.
//
// Nodes heartbeat every interval; one silent for the whole timeout (6 s by
// default, three missed heartbeats) is marked DOWN. The role change happens
// under the shard's lock, so it never lands in the middle of a write.
// Heartbeats themselves never take that lock.
//
// Each pass also asks for a sync of every node still SYNCING. Requests are
// idempotent (a running sync absorbs them), so this is a safety net: no node
// stays SYNCING forever because one request was missed.
type FailureDetector struct {
	Registry    *Registry
	Router      *Router
	Interval    time.Duration
	Timeout     time.Duration
	RequestSync func(nodeID string)
	Logger      *slog.Logger
}

// Run checks twice per heartbeat interval until ctx is done.
func (d *FailureDetector) Run(ctx context.Context) {
	ticker := time.NewTicker(d.Interval / 2)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			d.safeCheck()
		}
	}
}

func (d *FailureDetector) safeCheck() {
	defer func() { // keep detecting even if one pass fails
		if p := recover(); p != nil {
			d.Logger.Error(fmt.Sprintf("failure detection pass failed: %v", p))
		}
	}()
	d.Check()
}

// Check runs one detection pass.
func (d *FailureDetector) Check() {
	for _, stale := range d.Registry.Stale(d.Timeout) {
		lock := d.Router.ShardLock(stale.Shard)
		lock.Lock()
		d.Registry.MarkDownIfStale(stale.NodeID, d.Timeout)
		lock.Unlock()
	}
	if d.RequestSync != nil {
		for _, id := range d.Registry.Syncing() {
			d.RequestSync(id)
		}
	}
}
