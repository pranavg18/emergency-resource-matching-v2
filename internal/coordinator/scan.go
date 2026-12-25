package coordinator

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/pranavg18/emergency-resource-matching-v2/internal/scan"
)

// pageRows is how many rows one call to a node reads when the caller wants
// them all. A call that takes longer than NodeCallTimeout marks the node DOWN,
// so none may take longer the more is stored. Only tests change it.
var pageRows = 1000

// ScanResult is the reply to GET /data. Next is set on a page that is not the
// last, and Total with newest.
type ScanResult struct {
	Count   int               `json:"count"`
	Total   *int64            `json:"total,omitempty"`
	Next    string            `json:"next,omitempty"`
	Records []json.RawMessage `json:"records"`
}

// record is an envelope as its node sent it, with the fields a scan looks at.
type record struct {
	Key       string `json:"key"`
	Value     string `json:"value"`
	UpdatedAt string `json:"updated_at"`
	raw       json.RawMessage
}

// part is what one shard contributes to a scan.
type part struct {
	records []record
	next    string // the shard has more records, after this key
	total   int64
	read    int // records the shard's nodes sent
}

// Scan returns the live records that q asks for. It asks every shard in
// parallel and fails as a whole (503) if any shard cannot answer, rather than
// return a silently partial list.
func (rt *Router) Scan(ctx context.Context, q scan.Query) (ScanResult, error) {
	started := time.Now()
	parts := make([]part, rt.registry.ShardCount())
	errs := make([]error, len(parts))
	var wg sync.WaitGroup
	for shard := range parts {
		wg.Go(func() { parts[shard], errs[shard] = rt.scanShard(ctx, shard, q) })
	}
	wg.Wait()
	var records []record
	var total int64
	read, next := 0, ""
	for shard, p := range parts {
		if errs[shard] != nil {
			return ScanResult{}, errs[shard]
		}
		records = append(records, p.records...)
		total += p.total
		read += p.read
		if p.next != "" && (next == "" || p.next < next) {
			next = p.next
		}
	}
	result := ScanResult{Records: []json.RawMessage{}}
	switch {
	case q.Newest > 0:
		slices.SortFunc(records, func(a, b record) int { return strings.Compare(b.UpdatedAt, a.UpdatedAt) })
		records = records[:min(len(records), q.Newest)]
		result.Total = &total
	case q.Limit > 0:
		records, result.Next = firstPage(records, next, q.Limit)
	}
	for _, r := range records {
		result.Records = append(result.Records, r.raw)
	}
	result.Count = len(result.Records)
	rt.Metrics.scanned(q.Prefix, read, time.Since(started))
	return result, nil
}

// firstPage merges the shards' pages into one, in key order. next is the
// lowest key at which a shard stopped, "" if none did: after it that shard has
// records that are not here, so this page ends there at the latest.
func firstPage(records []record, next string, limit int) ([]record, string) {
	slices.SortFunc(records, func(a, b record) int { return strings.Compare(a.Key, b.Key) })
	if next != "" {
		records = slices.DeleteFunc(records, func(r record) bool { return r.Key > next })
	}
	if len(records) > limit {
		records, next = records[:limit], records[limit-1].Key
	}
	return records, next
}

// scanShard reads one shard's part: a single page if q has a limit, and
// otherwise page after page until the shard has no more.
func (rt *Router) scanShard(ctx context.Context, shard int, q scan.Query) (part, error) {
	rt.settle(shard)
	ask := q
	switch n := rt.registry.ShardCount(); {
	case q.Limit > 0:
		ask.Limit = (q.Limit + n - 1) / n // keys are spread evenly over the shards
	case q.Newest == 0:
		ask.Limit = pageRows
	}
	var all part
	for {
		var p part
		err := rt.lasting(ctx, shard, func(written string) bool { return strings.HasPrefix(written, q.Prefix) }, func() (err error) {
			p, err = rt.scanPage(ctx, shard, ask)
			return err
		})
		if err != nil {
			return part{}, err
		}
		all.records = append(all.records, p.records...)
		all.read += p.read
		all.total, all.next = p.total, p.next
		if q.Limit > 0 || p.next == "" {
			return all, nil
		}
		ask.After = p.next
	}
}

// scanPage asks the shard's readable nodes in turn until one answers. Any of
// them can continue where another stopped: they hold the same records.
func (rt *Router) scanPage(ctx context.Context, shard int, q scan.Query) (part, error) {
	for _, node := range rt.registry.Readable(shard) {
		reply, err := rt.nodes.call(ctx, http.MethodGet, node, "/internal/data", q.Values(), nil, NodeCallTimeout)
		if errors.Is(err, errReplaced) {
			return part{}, errNotLeader
		}
		if err != nil {
			rt.readFailed(shard, node, err)
			continue
		}
		if reply.Status != http.StatusOK {
			continue
		}
		if p, ok := parsePart(reply, q); ok {
			return p, nil
		}
	}
	return part{}, unavailable(shard, "no readable node is up")
}

// parsePart checks every record against q again. A node from before these
// lookups existed ignores them and returns all it has, and during an upgrade
// both kinds run side by side.
func parsePart(reply nodeReply, q scan.Query) (part, bool) {
	var raws []json.RawMessage
	if json.Unmarshal(reply.Body["records"], &raws) != nil || raws == nil {
		return part{}, false
	}
	p := part{records: make([]record, 0, len(raws)), read: len(raws)}
	for _, raw := range raws {
		r := record{raw: raw}
		if json.Unmarshal(raw, &r) != nil {
			return part{}, false
		}
		if r.Key > q.After && q.Matches(r.Value) {
			p.records = append(p.records, r)
		}
	}
	p.total = int64(len(p.records))
	for name, field := range map[string]any{"next": &p.next, "total": &p.total} {
		if value, ok := reply.Body[name]; ok && json.Unmarshal(value, field) != nil {
			return part{}, false
		}
	}
	return p, true
}
