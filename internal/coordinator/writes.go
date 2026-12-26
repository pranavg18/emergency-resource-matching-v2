package coordinator

import (
	"context"
	"time"
)

// Every storage node's database counts its own changes. A disk that was
// restored from a backup looks like the one it replaces, but has counted fewer.
// So the coordinators remember how far the database of each in-sync node has
// got.
//
// What they remember lags behind: a node reports its count with each heartbeat,
// and it is saved once a second at most, not with every write. That is safe,
// because a number that is too low never accuses a node that has everything. It
// only means that a backup from the last seconds before a full stop goes
// unnoticed.

// writesEvery is how often the counts are saved while records are written.
const writesEvery = time.Second

// Wrote notes how many changes a node's database has seen. A report about
// another database than the node has now arrived late, and is ignored.
func (r *Registry) Wrote(nodeID, storeID string, writes int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if shard, ok := r.shardOf[nodeID]; ok {
		if node := r.shards[shard].nodes[nodeID]; node.StoreID == storeID {
			node.Writes = max(node.Writes, writes)
		}
	}
}

// leastWritesLocked is how many changes the database storeID of a node has seen
// at least, by its own reports and by what was saved. Needs r.mu held.
func (r *Registry) leastWritesLocked(info *shardInfo, nodeID, storeID string) int64 {
	least := int64(0)
	if r.last.Stores[nodeID] == storeID {
		least = r.last.Writes[nodeID]
	}
	if node := info.nodes[nodeID]; node != nil && node.StoreID == storeID {
		least = max(least, node.Writes)
	}
	return least
}

// SaveWrites saves the counts of the in-sync nodes if any has grown.
func (r *Registry) SaveWrites() error {
	return r.saveUnless(func() bool {
		for _, info := range r.shards {
			if info.provisional { // nothing is saved about it yet
				continue
			}
			for id, storeID := range info.inSync {
				if storeID != "" && r.leastWritesLocked(info, id, storeID) > r.last.Writes[id] {
					return false
				}
			}
		}
		return true
	})
}

// FollowWrites calls SaveWrites until ctx is done. If a save fails, the next
// one makes up for it.
func (r *Registry) FollowWrites(ctx context.Context) {
	ticker := time.NewTicker(writesEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := r.SaveWrites(); err != nil {
				r.logger.Debug("counts of writes: " + err.Error())
			}
		}
	}
}
