package coordinator

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pranavg18/emergency-resource-matching-v2/internal/httpx"
)

// newTestFollower is the front of a coordinator that knows b as its leader. What
// b answers is up to leader.
func newTestFollower(t *testing.T, leader http.HandlerFunc) *Front {
	t.Helper()
	server := httptest.NewServer(leader)
	t.Cleanup(server.Close)
	peers := []Peer{{Name: "a"}, {Name: "b", HTTP: strings.TrimPrefix(server.URL, "http://")}}
	cfg := Config{Self: peers[0], Peers: peers}
	group := &Group{cfg: cfg, logger: quiet(), forget: func() {}}
	group.setLeader("b")
	f := NewFront(cfg, group, nil, quiet(), func(error) {})
	f.Metrics = func(http.ResponseWriter, *http.Request) {}
	return f
}

func call(f *Front, method, body string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	h := httpx.Wrap(f.Routes(), quiet(), QuietPaths, nil)
	h.ServeHTTP(rec, httptest.NewRequest(method, "/data/"+shard1Key, strings.NewReader(body)))
	return rec
}

func TestCallsArePassedOnUnchanged(t *testing.T) {
	f := newTestFollower(t, func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if r.Method != http.MethodPut || r.URL.Path != "/data/"+shard1Key || string(body) != `{"value": "ü" }` || r.Header.Get(forwardedHeader) != "a" {
			t.Errorf("the leader got %s %s %q", r.Method, r.URL, body)
		}
		w.WriteHeader(http.StatusConflict)
		_, _ = io.WriteString(w, `{"error":{"code":"VERSION_CONFLICT"}}`)
	})
	if rec := call(f, http.MethodPut, `{"value": "ü" }`); rec.Code != http.StatusConflict || rec.Body.String() != `{"error":{"code":"VERSION_CONFLICT"}}` {
		t.Errorf("answer = %d %s", rec.Code, rec.Body)
	}
}

// The leader dies with a call in its hands. A read can be made again. A write
// cannot: it may have been carried out.
func TestAWriteIsNeverRepeatedUnlessItDidNothing(t *testing.T) {
	for _, test := range []struct {
		name, method string
		first        http.HandlerFunc
		calls        int32
		status       int
	}{
		{"read lost", http.MethodGet, func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }, 2, http.StatusOK},
		{"write lost", http.MethodPut, func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }, 1, http.StatusServiceUnavailable},
		{"write refused", http.MethodPut, func(w http.ResponseWriter, _ *http.Request) { httpx.WriteError(w, errNotLeader) }, 2, http.StatusOK},
	} {
		t.Run(test.name, func(t *testing.T) {
			var calls atomic.Int32
			f := newTestFollower(t, func(w http.ResponseWriter, r *http.Request) {
				if calls.Add(1) == 1 {
					test.first(w, r)
					return
				}
				_, _ = io.WriteString(w, `{}`)
			})
			if rec := call(f, test.method, `{"value":"{}"}`); rec.Code != test.status || calls.Load() != test.calls {
				t.Errorf("%d after %d calls, want %d after %d", rec.Code, calls.Load(), test.status, test.calls)
			}
		})
	}
}

// A leader that hands over answers its last calls when it no longer leads.
func TestTheAnswerOfALeaderThatHandedOverCounts(t *testing.T) {
	var f *Front
	f = newTestFollower(t, func(w http.ResponseWriter, _ *http.Request) {
		f.group.setLeader("")
		time.Sleep(100 * time.Millisecond)
		_, _ = io.WriteString(w, `{"version":2}`)
	})
	if rec := call(f, http.MethodPut, `{"value":"{}"}`); rec.Code != http.StatusOK {
		t.Errorf("answer = %d %s", rec.Code, rec.Body)
	}
}

func TestAFrozenLeaderIsNotWaitedForLonger(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	var f *Front
	f = newTestFollower(t, func(http.ResponseWriter, *http.Request) {
		f.group.setLeader("")
		<-release
	})
	started := time.Now()
	if rec := call(f, http.MethodPut, `{"value":"{}"}`); rec.Code != http.StatusServiceUnavailable {
		t.Errorf("answer = %d %s", rec.Code, rec.Body)
	}
	if took := time.Since(started); took > lateAnswers+2*time.Second {
		t.Errorf("gave up after %v", took)
	}
}

func TestAPassedOnCallIsNotPassedOnAgain(t *testing.T) {
	f := newTestFollower(t, func(http.ResponseWriter, *http.Request) { t.Error("passed on twice") })
	req := httptest.NewRequest(http.MethodGet, "/data/"+shard1Key, nil)
	req.Header.Set(forwardedHeader, "c")
	rec := httptest.NewRecorder()
	f.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), "NOT_LEADER") {
		t.Errorf("answer = %d %s", rec.Code, rec.Body)
	}
}

// Before it lets another coordinator lead, the leader finishes what it began,
// and begins nothing new.
func TestHandingOverWaitsForRunningCalls(t *testing.T) {
	f := newTestFollower(t, func(http.ResponseWriter, *http.Request) {})
	f.leading.Store(&API{})
	began, finish := make(chan struct{}), make(chan struct{})
	req := httptest.NewRequest(http.MethodPut, "/", nil)
	first := make(chan *answer, 1)
	go func() {
		first <- f.lead(req, func(_ *API, w http.ResponseWriter, _ *http.Request) {
			close(began)
			<-finish
			w.WriteHeader(http.StatusTeapot)
		})
	}()
	<-began
	handedOver := make(chan struct{})
	go func() { f.HandOver(); close(handedOver) }()
	select {
	case <-handedOver:
		t.Error("handed over in the middle of a call")
	case <-time.After(50 * time.Millisecond):
	}
	if a := f.lead(req, func(*API, http.ResponseWriter, *http.Request) { t.Error("began a new call") }); a != nil {
		t.Errorf("a new call got %+v", a)
	}
	close(finish)
	if a := <-first; a == nil || a.status != http.StatusTeapot {
		t.Errorf("the running call got %+v", a)
	}
	<-handedOver
}

// A new leader is called before the storage nodes are back.
func TestTheFirstCallsWaitForTheStorageNodes(t *testing.T) {
	rt, registered := newTestPair(t, ok, ok)
	url := registered.Node("s1-a").URL
	r := restarted("s1-a")
	rt = NewRouter(r, rt.nodes, quiet())
	time.AfterFunc(50*time.Millisecond, func() {
		_, _ = r.Register(Registration{NodeID: "s1-a", Shard: 1, URL: url, StoreID: "store-of-s1-a"})
	})
	if _, err := rt.Put(context.Background(), shard1Key, "{}", nil); err != nil {
		t.Errorf("put: %v", err)
	}
	// Later, a shard without a primary fails at once.
	r = restarted("s1-a")
	rt = NewRouter(r, rt.nodes, quiet())
	rt.started = time.Now().Add(-settling)
	started := time.Now()
	if _, err := rt.Put(context.Background(), shard1Key, "{}", nil); err == nil || time.Since(started) > time.Second {
		t.Errorf("put = %v after %v", err, time.Since(started))
	}
}
