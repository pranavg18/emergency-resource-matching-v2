package coordinator

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/pranavg18/emergency-resource-matching-v2/internal/httpx"
)

// newTestCluster is a coordinator with two in-sync nodes per shard, all
// played by one healthy server that answers every call at once.
func newTestCluster(t *testing.T) (http.Handler, *Registry) {
	t.Helper()
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"version":1,"updated_at":"2026-01-01T00:00:00.000Z","records":[],"keys":0}`)
	}))
	t.Cleanup(node.Close)
	registry := newTestRegistry(nil)
	for _, id := range []string{"s0-a", "s1-a", "s2-a", "s0-b", "s1-b", "s2-b"} {
		if _, err := registry.Register(Registration{NodeID: id, Shard: int(id[1] - '0'), URL: node.URL}); err != nil {
			t.Fatal(err)
		}
		if strings.HasSuffix(id, "-b") && !registry.MarkInSync(id, "") {
			t.Fatalf("%s is not in sync", id)
		}
	}
	nodes := &Nodes{Client: httpx.NewClient()}
	api := &API{Registry: registry, Router: NewRouter(registry, nodes, quiet()), Nodes: nodes}
	routes := &httpx.Router{}
	for _, route := range leaderRoutes {
		routes.Handle(route.method, route.pattern, func(w http.ResponseWriter, r *http.Request) { route.handle(api, w, r) })
	}
	return httpx.Wrap(routes, quiet(), QuietPaths, nil), registry
}

// A call cut short because the caller left says nothing about the node, so it
// must not count as the node failing.
func TestACallerThatHangsUpTakesNoNodeDown(t *testing.T) {
	const key = "/data/request:11111111-1111-4111-8111-111111111111"
	for _, call := range []struct{ method, target, body string }{
		{"GET", key, ""},
		{"PUT", key, `{"value":"{}"}`},
		{"DELETE", key, ""},
		{"GET", "/data?prefix=request:", ""},
	} {
		t.Run(call.method+" "+call.target, func(t *testing.T) {
			h, registry := newTestCluster(t)
			hungUp, cancel := context.WithCancel(context.Background())
			cancel()
			req := httptest.NewRequest(call.method, call.target, strings.NewReader(call.body)).WithContext(hungUp)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Errorf("status = %d: %s", rec.Code, rec.Body)
			}
			for _, shard := range registry.Snapshot() {
				for _, node := range shard.Nodes {
					if node.State != Up {
						t.Errorf("%s is %s", node.NodeID, node.State)
					}
				}
			}
		})
	}
}
