package coordinator

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/pranavg18/emergency-resource-matching-v2/internal/httpx"
)

const shard1Key = "request:11111111-1111-4111-8111-111111111111"

// newTestPair is shard 1 with two in-sync nodes: s1-a, the primary, and s1-b.
// Each answers every call with its handler's status and a valid write reply.
func newTestPair(t *testing.T, a, b func(r *Registry) int) (*Router, *Registry) {
	t.Helper()
	r := newTestRegistry(nil)
	start := func(id string, handle func(r *Registry) int) {
		node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(handle(r))
			_, _ = io.WriteString(w, `{"version":1,"updated_at":"2026-01-01T00:00:00.000Z"}`)
		}))
		t.Cleanup(node.Close)
		if _, err := r.Register(Registration{NodeID: id, Shard: 1, URL: node.URL}); err != nil {
			t.Fatal(err)
		}
	}
	start("s1-a", a)
	start("s1-b", b)
	if !r.MarkInSync("s1-b", "") {
		t.Fatal("s1-b is not in sync")
	}
	return NewRouter(r, httpx.NewClient(), quiet()), r
}

func ok(*Registry) int     { return http.StatusOK }
func broken(*Registry) int { return http.StatusInternalServerError }

// The primary accepts a write, then restarts and registers again before the
// write is copied. It has to sync now and s1-b leads, so the write counts only
// if s1-b has it.
func TestAWriteIsAcknowledgedOnlyIfEveryInSyncNodeHasIt(t *testing.T) {
	restarts := func(r *Registry) int {
		_, _ = r.Register(Registration{NodeID: "s1-a", Shard: 1, URL: r.Node("s1-a").URL})
		return http.StatusOK
	}
	copies := 0
	rt, r := newTestPair(t, restarts, func(*Registry) int { copies++; return http.StatusOK })
	if _, err := rt.Put(context.Background(), shard1Key, "{}", nil); err != nil {
		t.Errorf("put: %v", err)
	}
	if p := r.Primary(1); p == nil || p.NodeID != "s1-b" || copies != 1 {
		t.Errorf("primary = %+v, copies on s1-b = %d; want s1-b with 1", p, copies)
	}

	rt, _ = newTestPair(t, restarts, broken)
	if _, err := rt.Put(context.Background(), shard1Key, "{}", nil); err == nil {
		t.Error("acknowledged a write that the only in-sync node lacks")
	}
}

func TestAWriteIsNotAcknowledgedWhileTheInSyncSetCannotBeSaved(t *testing.T) {
	rt, r := newTestPair(t, ok, broken)
	full := false
	var saved [][]string
	r.Restore(nil, func(state SavedState) error {
		if full {
			return errors.New("disk full")
		}
		saved = state.InSync
		return nil
	})
	if err := r.Persist(); err != nil {
		t.Fatal(err)
	}

	full = true // s1-b misses this write, and the set on disk still names it
	if _, err := rt.Put(context.Background(), shard1Key, "{}", nil); err == nil {
		t.Error("put: acknowledged, but s1-b could lead after a restart")
	}
	if _, err := rt.Delete(context.Background(), shard1Key, nil); err == nil {
		t.Error("delete: acknowledged, but s1-b could lead after a restart")
	}
	full = false
	if _, err := rt.Put(context.Background(), shard1Key, "{}", nil); err != nil {
		t.Errorf("put after the disk recovered: %v", err)
	}
	if len(saved[1]) != 1 || saved[1][0] != "s1-a" {
		t.Errorf("saved set = %v, want [s1-a]", saved[1])
	}
}
