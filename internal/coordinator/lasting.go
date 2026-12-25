package coordinator

import (
	"context"
	"errors"
	"net/http"
	"sync"

	"github.com/pranavg18/emergency-resource-matching-v2/internal/httpx"
)

// A node's answer can tell of something that is undone later. While a write
// runs, the primary has it and a replica may not. If the primary and this
// coordinator died now, the replica would lead without it. The same is true
// after a write that failed halfway, and as long as the saved in-sync set still
// names a node that has left it. So nothing a node says is passed on until
// every node that could lead under a later coordinator knows it as well.

// progress is what reads need to know about the writes of one shard.
type progress struct {
	mu     sync.Mutex
	key    string        // of the write that is running
	done   chan struct{} // closed when it ends; nil if none is running
	failed int           // writes that may have reached only some of the nodes
}

// begin notes that a write of key starts. The caller holds the shard lock, and
// calls end with the write's result before it lets go.
func (p *progress) begin(key string) (end func(err error)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.key, p.done = key, make(chan struct{})
	return func(err error) {
		p.mu.Lock()
		defer p.mu.Unlock()
		if err != nil && !isRefusal(err) {
			p.failed++
		}
		close(p.done)
		p.done = nil
	}
}

func (p *progress) failures() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.failed
}

// wait returns once the write that is running now has ended, if it is one of a
// key that matters.
func (p *progress) wait(matters func(key string) bool) {
	p.mu.Lock()
	done := p.done
	if done != nil && !matters(p.key) {
		done = nil
	}
	p.mu.Unlock()
	if done != nil {
		<-done
	}
}

// isRefusal reports whether err is a node's 4xx answer, as to a write whose
// if_version is not the current one. Such a write changed nothing, not even on
// a primary that died before it answered: it had the same record, so it would
// have refused as well.
func isRefusal(err error) bool {
	var answer *httpx.Error
	return errors.As(err, &answer) && answer.Status < http.StatusInternalServerError
}

// readAttempts is how often a read is made again because a write failed
// halfway meanwhile. That is rare, so twice in a row is hardly ever seen.
const readAttempts = 5

// lasting runs read, which asks nodes of one shard, until its answer lasts.
// matters tells which keys the answer depends on.
func (rt *Router) lasting(ctx context.Context, shard int, matters func(key string) bool, read func() error) error {
	writes := &rt.writes[shard]
	for range readAttempts {
		// In this order: if a write failed before because another coordinator
		// has taken over, then this one is not confirmed any more.
		failures := writes.failures()
		confirmed := rt.confirm()
		err := read()
		writes.wait(matters)
		again := writes.failures() != failures
		if err := rt.lasts(ctx, shard, confirmed); err != nil {
			return err
		}
		if !again || err != nil && !isRefusal(err) {
			return err
		}
	}
	return unavailable(shard, "its writes keep failing")
}

// lasts returns nil if this coordinator still leads, as confirmed tells, and a
// later one would start from the in-sync set that this one has.
func (rt *Router) lasts(ctx context.Context, shard int, confirmed func() error) error {
	unsaved := rt.registry.Persist()
	if err := confirmed(); err != nil {
		return err
	}
	if unsaved != nil {
		httpx.Logger(ctx).Error("not answered", "exc", unsaved.Error())
		return unavailable(shard, "cannot save which nodes hold every write")
	}
	return nil
}

// certain returns a write's error. A refusal tells the caller what the shard
// holds, just as a read does, so it has to last as well.
func (rt *Router) certain(ctx context.Context, shard int, err error) error {
	if err != nil && isRefusal(err) {
		if err := rt.lasts(ctx, shard, rt.Confirm); err != nil {
			return err
		}
	}
	return err
}
