package coordinator

import (
	"reflect"
	"sync"
	"testing"
	"time"
)

// These cover sync scheduling races that depend on timing which cannot be
// forced over HTTP, so they drive the manager with a scripted attempt.

func waitUntil(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met in time")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

type recorder struct {
	mu       sync.Mutex
	attempts []string
}

func (r *recorder) add(id string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.attempts = append(r.attempts, id)
	return len(r.attempts)
}

func (r *recorder) list() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.attempts...)
}

// The worker decides to give up (the node looked DOWN); before it retires, a
// heartbeat re-admits the node and asks for a sync. That request must not be
// swallowed, or the node stays SYNCING forever.
func TestAReadmissionWhileTheWorkerIsExitingStillGetsSynced(t *testing.T) {
	m := NewSyncManager(nil, nil, nil, quiet())
	rec := &recorder{}
	decided, proceed := make(chan struct{}), make(chan struct{})
	m.attempt = func(id string) outcome {
		if rec.add(id) == 1 {
			close(decided)
			<-proceed // paused between "abandon" and retiring
			return abandon
		}
		return done
	}
	m.Request("s1-b")
	<-decided
	m.Request("s1-b") // the re-admission arrives now
	close(proceed)
	waitUntil(t, func() bool { return !m.Running("s1-b") })
	if got := rec.list(); !reflect.DeepEqual(got, []string{"s1-b", "s1-b"}) {
		t.Fatalf("attempts = %v", got)
	}
}

func TestRequestsWhileRunningCoalesceIntoOneMoreAttempt(t *testing.T) {
	m := NewSyncManager(nil, nil, nil, quiet())
	rec := &recorder{}
	gate := make(chan struct{})
	m.attempt = func(id string) outcome {
		if rec.add(id) == 1 {
			<-gate
		}
		return done
	}
	m.Request("s1-b")
	waitUntil(t, func() bool { return len(rec.list()) == 1 })
	for i := 0; i < 5; i++ {
		m.Request("s1-b")
	}
	close(gate)
	waitUntil(t, func() bool { return !m.Running("s1-b") })
	if got := len(rec.list()); got != 2 {
		t.Fatalf("attempts = %d, want 2", got)
	}
}

func TestEpochsAlwaysIncrease(t *testing.T) {
	m := NewSyncManager(nil, nil, nil, quiet())
	last := int64(0)
	for i := 0; i < 1000; i++ {
		epoch := m.NextEpoch()
		if epoch <= last {
			t.Fatalf("epoch %d after %d", epoch, last)
		}
		last = epoch
	}
	if last < 1_600_000_000*int64(time.Second) { // clock-based, so it outlives a coordinator restart
		t.Fatalf("epoch %d is not clock-based", last)
	}
}

func TestTheFailureDetectorKeepsAskingForSyncsOfSyncingNodes(t *testing.T) {
	r := newTestRegistry(nil)
	for _, id := range []string{"s0-a", "s0-b", "s2-a", "s2-b"} {
		mustRegister(t, r, id, int(id[1]-'0'))
	}
	var requested []string
	d := &FailureDetector{Registry: r, Router: NewRouter(r, nil, quiet()), Interval: 2 * time.Second,
		Timeout: 6 * time.Second, RequestSync: func(id string) { requested = append(requested, id) }, Logger: quiet()}
	d.Check()
	if !reflect.DeepEqual(requested, []string{"s0-b", "s2-b"}) {
		t.Fatalf("requested = %v", requested)
	}
}
