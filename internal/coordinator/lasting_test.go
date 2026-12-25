package coordinator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pranavg18/emergency-resource-matching-v2/internal/contract"
	"github.com/pranavg18/emergency-resource-matching-v2/internal/httpx"
	"github.com/pranavg18/emergency-resource-matching-v2/internal/scan"
)

// fakeNode is a storage node with one record, shard1Key, whose value is the
// text of its version.
type fakeNode struct {
	url string

	mu      sync.Mutex
	version int
	store   string                           // the database it has now
	copying func(w http.ResponseWriter) bool // runs before it takes a copy; false: it answered already
}

func (n *fakeNode) set(change func()) {
	n.mu.Lock()
	defer n.mu.Unlock()
	change()
}

func (n *fakeNode) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	n.mu.Lock()
	defer n.mu.Unlock()
	refuse := func(status int, code string) {
		w.WriteHeader(status)
		_, _ = fmt.Fprintf(w, `{"error":{"code":%q,"message":"refused"}}`, code)
	}
	envelope := func() string {
		return fmt.Sprintf(`{"key":%q,"value":"%d","version":%d,"updated_at":"2026-01-01T00:00:00.000Z"}`, shard1Key, n.version, n.version)
	}
	if want := r.Header.Get(contract.StoreHeader); want != "" && want != n.store {
		refuse(http.StatusConflict, "OTHER_STORE")
		return
	}
	switch {
	case strings.HasPrefix(r.URL.Path, "/internal/replica/"):
		copying := n.copying
		n.mu.Unlock()
		done := copying == nil || copying(w)
		n.mu.Lock()
		if done {
			n.version++
			_, _ = io.WriteString(w, `{}`)
		}
	case r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, shard1Key):
		var body struct {
			IfVersion *int `json:"if_version"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body.IfVersion != nil && *body.IfVersion != n.version {
			refuse(http.StatusConflict, "VERSION_CONFLICT")
			return
		}
		n.version++
		_, _ = io.WriteString(w, envelope())
	case r.URL.Path == "/internal/data":
		_, _ = fmt.Fprintf(w, `{"records":[%s]}`, envelope())
	case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, shard1Key):
		_, _ = io.WriteString(w, envelope())
	default:
		refuse(http.StatusNotFound, "NOT_FOUND")
	}
}

// newFakePair is shard 1 with two in-sync nodes that have version 1: s1-a, the
// primary, and s1-b.
func newFakePair(t *testing.T) (rt *Router, r *Registry, a, b *fakeNode) {
	t.Helper()
	r = newTestRegistry(nil)
	start := func(id string) *fakeNode {
		node := &fakeNode{version: 1, store: "store-of-" + id}
		server := httptest.NewServer(node)
		t.Cleanup(server.Close)
		node.url = server.URL
		if _, err := r.Register(Registration{NodeID: id, Shard: 1, URL: node.url, StoreID: node.store}); err != nil {
			t.Fatal(err)
		}
		return node
	}
	a, b = start("s1-a"), start("s1-b")
	if !r.MarkInSync("s1-b", b.store) {
		t.Fatal("s1-b is not in sync")
	}
	return NewRouter(r, &Nodes{Client: httpx.NewClient()}, quiet()), r, a, b
}

// seen is the version a read of shard1Key returns, or its error.
func seen(rt *Router) string {
	raw, err := rt.Get(context.Background(), shard1Key)
	if err != nil {
		return err.Error()
	}
	var envelope struct{ Value string }
	_ = json.Unmarshal(raw, &envelope)
	return envelope.Value
}

// listed is the same through a scan.
func listed(rt *Router) string {
	found, err := rt.scanShard(context.Background(), 1, scan.Query{Prefix: "request:"})
	if err != nil {
		return err.Error()
	}
	return found.records[0].Value
}

// within returns what f returns, or "" if it takes long, though less than
// NodeCallTimeout: after that, a write no longer waits for a stuck node.
func within(f func() string) string {
	answer := make(chan string, 1)
	go func() { answer <- f() }()
	select {
	case text := <-answer:
		return text
	case <-time.After(1500 * time.Millisecond):
		return ""
	}
}

func TestAReadDoesNotTellOfAWriteThatIsNotEverywhere(t *testing.T) {
	rt, _, a, b := newFakePair(t)
	arrived, goOn := make(chan struct{}), make(chan struct{})
	b.copying = func(http.ResponseWriter) bool { close(arrived); <-goOn; return true }
	written := make(chan error, 1)
	go func() {
		_, err := rt.Put(context.Background(), shard1Key, "2", nil)
		written <- err
	}()
	<-arrived // the primary has version 2, s1-b does not

	answers := make(chan string, 2)
	go func() { answers <- "read " + seen(rt) }()
	go func() { answers <- "listed " + listed(rt) }()
	select {
	case answer := <-answers:
		t.Errorf("%s while only %s had it", answer, a.url)
	case <-time.After(200 * time.Millisecond):
	}
	// What the write does not touch is answered at once.
	if other := within(func() string {
		_, err := rt.Get(context.Background(), "request:aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa")
		return err.Error()
	}); !strings.Contains(other, "refused") {
		t.Errorf("another record: %q", other)
	}
	if other := within(func() string {
		_, err := rt.scanShard(context.Background(), 1, scan.Query{Prefix: "resource:"})
		return fmt.Sprint(err)
	}); other != "<nil>" {
		t.Errorf("another kind of record: %q", other)
	}

	close(goOn)
	if err := <-written; err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if answer := within(func() string { return <-answers }); !strings.HasSuffix(answer, " 2") {
			t.Errorf("after the write: %q", answer)
		}
	}
}

// The primary takes a write, restarts, and has to sync. The new primary did not
// get the write, so it never happened. A read had found it already.
func TestAReadForgetsAWriteThatFailedHalfway(t *testing.T) {
	for name, read := range map[string]func(*Router) string{"get": seen, "scan": listed} {
		t.Run(name, func(t *testing.T) {
			rt, r, a, b := newFakePair(t)
			arrived, goOn := make(chan struct{}), make(chan struct{})
			b.copying = func(w http.ResponseWriter) bool {
				close(arrived)
				<-goOn
				w.WriteHeader(http.StatusInternalServerError)
				return false
			}
			written := make(chan error, 1)
			go func() {
				_, err := rt.Put(context.Background(), shard1Key, "2", nil)
				written <- err
			}()
			<-arrived
			answer := make(chan string, 1)
			go func() { answer <- read(rt) }()
			time.Sleep(100 * time.Millisecond) // it has version 2 by now, from s1-a

			if _, err := r.Register(Registration{NodeID: "s1-a", Shard: 1, URL: a.url, StoreID: a.store}); err != nil {
				t.Fatal(err)
			}
			close(goOn)
			if err := <-written; err == nil {
				t.Error("the write was acknowledged")
			}
			if got := <-answer; got == "2" {
				t.Error("the read tells of a write that never happened")
			}
			if _, err := r.Heartbeat("s1-b"); err != nil {
				t.Fatal(err)
			}
			if got := read(rt); got != "1" {
				t.Errorf("then: %q", got)
			}
		})
	}
}

// s1-b left the in-sync set, but the saved set still names it. It could lead
// under the next coordinator, without what s1-a has.
func TestNothingIsToldWhileTheInSyncSetCannotBeSaved(t *testing.T) {
	rt, r, _, _ := newFakePair(t)
	full := false
	r.Restore(SavedState{}, func(SavedState) error {
		if full {
			return errors.New("disk full")
		}
		return nil
	})
	if err := r.Persist(); err != nil {
		t.Fatal(err)
	}
	if got := seen(rt); got != "1" {
		t.Fatalf("at first: %q", got)
	}

	full = true
	r.MarkDown("s1-b", "test")
	stale := int64(7)
	refused := func() string {
		_, err := rt.Put(context.Background(), shard1Key, "2", &stale)
		return err.Error()
	}
	for name, got := range map[string]string{"get": seen(rt), "scan": listed(rt), "refused write": refused()} {
		if !strings.Contains(got, "cannot save") {
			t.Errorf("%s = %q", name, got)
		}
	}
	full = false
	if get, list, write := seen(rt), listed(rt), refused(); get != "1" || list != "1" || !strings.Contains(write, "VERSION_CONFLICT") {
		t.Errorf("saved again: %q, %q, %q", get, list, write)
	}
	if n := rt.writes[1].failures(); n != 0 {
		t.Errorf("%d writes failed halfway; a refused one changed nothing, so no read is made again for it", n)
	}
}

// Another coordinator may lead by now, with a newer version on other nodes.
func TestNoWriteIsRefusedWithoutConfirmation(t *testing.T) {
	rt, _, _, _ := newFakePair(t)
	rt.Confirm = func() error { return errNotLeader }
	stale := int64(7)
	if _, err := rt.Put(context.Background(), shard1Key, "2", &stale); !errors.Is(err, errNotLeader) {
		t.Errorf("put = %v", err)
	}
	if _, err := rt.Delete(context.Background(), "request:aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa", nil); !errors.Is(err, errNotLeader) {
		t.Errorf("delete = %v", err)
	}
}

// A read is confirmed, and only then does the write whose result it finds fail,
// because another coordinator leads now. That confirmation came too early.
func TestAWriteThatFailedBecauseOfANewLeaderIsNotRead(t *testing.T) {
	rt, _, _, b := newFakePair(t)
	arrived, goOn := make(chan struct{}), make(chan struct{})
	b.copying = func(w http.ResponseWriter) bool {
		close(arrived)
		<-goOn
		w.WriteHeader(http.StatusConflict)
		_, _ = io.WriteString(w, `{"error":{"code":"STALE_COORDINATOR","message":"replaced"}}`)
		return false
	}
	failed := make(chan error, 1)
	go func() {
		_, err := rt.Put(context.Background(), shard1Key, "2", nil)
		failed <- err
	}()
	<-arrived
	var asked atomic.Int64
	rt.Confirm = func() error {
		if asked.Add(1) > 1 {
			return errNotLeader
		}
		close(goOn)
		if err := <-failed; !errors.Is(err, errReplaced) {
			t.Errorf("put = %v", err)
		}
		return nil
	}
	if got := seen(rt); got != errNotLeader.Error() {
		t.Errorf("read %q", got)
	}
}

func TestANodeWithAnotherDatabaseIsNotAsked(t *testing.T) {
	for name, use := range map[string]func(*Router) string{
		"get": seen, "scan": listed,
		"put": func(rt *Router) string {
			result, err := rt.Put(context.Background(), shard1Key, "2", nil)
			return fmt.Sprint(result.Version-1, err)
		},
	} {
		t.Run(name, func(t *testing.T) {
			rt, r, a, _ := newFakePair(t)
			a.set(func() { a.version, a.store = 0, "a new one" }) // back at once, and empty
			want := map[string]string{"put": "1 <nil>"}[name]
			if want == "" {
				want = "1"
			}
			if got := use(rt); got != want {
				t.Errorf("got %q, want %q", got, want)
			}
			if p := r.Primary(1); p == nil || p.NodeID != "s1-b" {
				t.Errorf("primary = %+v", p)
			}
		})
	}
}
