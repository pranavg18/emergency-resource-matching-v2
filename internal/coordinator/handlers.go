package coordinator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/hashicorp/raft"

	"github.com/pranavg18/emergency-resource-matching-v2/internal/contract"
	"github.com/pranavg18/emergency-resource-matching-v2/internal/httpx"
	"github.com/pranavg18/emergency-resource-matching-v2/internal/scan"
)

// MaxNodeIDLength bounds node ids and store ids, in characters.
const MaxNodeIDLength = 64

// QuietPaths are polled every few seconds and logged at DEBUG.
var QuietPaths = map[string]bool{
	"/healthz": true, "/readyz": true, "/metrics": true, "/internal/nodes/heartbeat": true,
	"/internal/stats": true, statusPath: true,
}

// API is the work of the leading coordinator.
type API struct {
	Config   Config
	Registry *Registry
	Router   *Router
	Nodes    *Nodes
	Group    *Group // nil in tests of a leader without a group
}

// leaderRoutes are the calls that only the leader can answer.
var leaderRoutes = []struct {
	method, pattern string
	handle          func(*API, http.ResponseWriter, *http.Request)
}{
	{"POST", "/internal/nodes/register", (*API).register},
	{"POST", "/internal/nodes/heartbeat", (*API).heartbeat},
	{"POST", joinPath, (*API).join},
	{"PUT", "/data/{key}", (*API).putData},
	{"GET", "/data/{key}", (*API).getData},
	{"DELETE", "/data/{key}", (*API).deleteData},
	{"GET", "/data", (*API).scanData},
	{"GET", "/cluster", (*API).cluster},
}

// reply writes v, or err as an error response; anything that is not already
// an *httpx.Error is logged and becomes a 500.
func reply(w http.ResponseWriter, r *http.Request, v any, err error) {
	if err == nil {
		if raw, ok := v.(json.RawMessage); ok {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(raw)
			return
		}
		httpx.WriteJSON(w, http.StatusOK, v)
		return
	}
	var apiErr *httpx.Error
	if !errors.As(err, &apiErr) {
		httpx.Logger(r.Context()).Error("unhandled error", "exc", err.Error())
		apiErr = httpx.Internal()
	}
	httpx.WriteError(w, apiErr)
}

// join takes another coordinator into the group.
func (a *API) join(w http.ResponseWriter, r *http.Request) {
	body, apiErr := httpx.ReadObject(r)
	if apiErr != nil {
		reply(w, r, nil, apiErr)
		return
	}
	id, _ := body.String("id")
	reply(w, r, struct{}{}, a.Group.Join(raft.ServerID(id)))
}

func nodeID(body httpx.Object) (string, error) {
	id, ok := body.String("node_id")
	if !ok || strings.TrimSpace(id) == "" || utf8.RuneCountInString(id) > MaxNodeIDLength {
		return "", httpx.Invalid("node_id must be a non-empty string of at most %d characters", MaxNodeIDLength)
	}
	return id, nil
}

func (a *API) register(w http.ResponseWriter, r *http.Request) {
	body, apiErr := httpx.ReadObject(r)
	if apiErr != nil {
		reply(w, r, nil, apiErr)
		return
	}
	id, err := nodeID(body)
	if err != nil {
		reply(w, r, nil, err)
		return
	}
	shard, ok := body.Int("shard", 0)
	if !ok || shard >= int64(a.Registry.ShardCount()) {
		reply(w, r, nil, httpx.Invalid("shard must be an integer between 0 and %d", a.Registry.ShardCount()-1))
		return
	}
	url, ok := body.String("url")
	if !ok || !(strings.HasPrefix(url, "http://") || strings.HasPrefix(url, "https://")) {
		reply(w, r, nil, httpx.Invalid("url must be an http(s) URL"))
		return
	}
	maxVersion := int64(0)
	if body.Has("max_version") { // absent means 0; null is not an integer
		if maxVersion, ok = body.Int("max_version", 0); !ok {
			reply(w, r, nil, httpx.Invalid("max_version must be an integer >= 0"))
			return
		}
	}
	storeID := ""
	if body.Has("store_id") {
		if storeID, ok = body.String("store_id"); !ok || utf8.RuneCountInString(storeID) > MaxNodeIDLength {
			reply(w, r, nil, httpx.Invalid("store_id must be a string of at most %d characters", MaxNodeIDLength))
			return
		}
	}
	writes := int64(0)
	if body.Has("writes") {
		if writes, ok = body.Int("writes", 0); !ok {
			reply(w, r, nil, httpx.Invalid("writes must be an integer >= 0"))
			return
		}
	}
	if err := a.checkGeneration(r, id, body); err != nil {
		reply(w, r, nil, err)
		return
	}
	node, err := a.Registry.Register(Registration{
		NodeID: id, Shard: int(shard), URL: strings.TrimRight(url, "/"), StoreID: storeID, MaxVersion: maxVersion,
		Writes: writes, Counts: body.Has("writes"),
	})
	var conflict *RegistryError
	if errors.As(err, &conflict) {
		reply(w, r, nil, httpx.Invalid("%s", conflict.Message))
		return
	}
	var older *OlderCopy
	if errors.As(err, &older) {
		e := httpx.NewError(http.StatusConflict, "OLDER_COPY", "%s; give it a new store id, then register again", older)
		e.Extra = map[string]any{"writes": older.Least}
		reply(w, r, nil, e)
		return
	}
	reply(w, r, map[string]any{
		"node_id":               node.NodeID,
		"state":                 node.State,
		"role":                  node.Role,
		"heartbeat_interval_ms": a.Config.HeartbeatIntervalMS,
	}, err)
}

// checkGeneration takes a node only if it has saved this coordinator's
// generation, and so refuses every earlier coordinator. Otherwise one that was
// replaced without noticing could still write to a node this one relies on.
func (a *API) checkGeneration(r *http.Request, nodeID string, body httpx.Object) error {
	if !body.Has("generation") {
		if len(a.Config.Peers) > 1 {
			return httpx.Invalid("%s runs a version that cannot refuse a replaced coordinator; a group of them needs a newer one", nodeID)
		}
		httpx.Logger(r.Context()).Warn(fmt.Sprintf("node %s runs a version that cannot refuse a replaced coordinator", nodeID))
		return nil
	}
	saved, ok := body.Int("generation", 0)
	switch {
	case !ok:
		return httpx.Invalid("generation must be an integer >= 0")
	case saved > a.Nodes.Generation:
		a.Nodes.replaced(fmt.Sprintf("%s has been called by a newer coordinator, generation %d", nodeID, saved))
		return errReplaced
	case saved < a.Nodes.Generation:
		e := httpx.NewError(http.StatusConflict, "NEW_GENERATION", "save this coordinator's generation, then register again")
		e.Extra = map[string]any{"generation": a.Nodes.Generation}
		return e
	}
	return nil
}

func (a *API) heartbeat(w http.ResponseWriter, r *http.Request) {
	body, apiErr := httpx.ReadObject(r)
	if apiErr != nil {
		reply(w, r, nil, apiErr)
		return
	}
	id, err := nodeID(body)
	if err != nil {
		reply(w, r, nil, err)
		return
	}
	if body.Has("writes") {
		writes, valid := body.Int("writes", 0)
		storeID, named := body.String("store_id")
		if !valid || !named {
			reply(w, r, nil, httpx.Invalid("writes must be an integer >= 0 and come with a store_id"))
			return
		}
		a.Registry.Wrote(id, storeID, writes)
	}
	node, err := a.Registry.Heartbeat(id)
	if errors.Is(err, ErrUnknownNode) {
		reply(w, r, nil, httpx.NewError(http.StatusNotFound, "UNKNOWN_NODE", "%s is not registered; register again", id))
		return
	}
	reply(w, r, map[string]string{"state": node.State, "role": node.Role}, err)
}

// --- Data API: the only storage interface the services see ----------------

func checkedKey(r *http.Request) (string, error) {
	key := r.PathValue("key")
	if !contract.ValidKey(key) {
		return "", httpx.Invalid("malformed key %q", key)
	}
	return key, nil
}

func (a *API) putData(w http.ResponseWriter, r *http.Request) {
	key, err := checkedKey(r)
	if err != nil {
		reply(w, r, nil, err)
		return
	}
	body, apiErr := httpx.ReadObject(r)
	if apiErr != nil {
		reply(w, r, nil, apiErr)
		return
	}
	value, ok := body.String("value")
	if !ok {
		reply(w, r, nil, httpx.Invalid("value must be a string holding the record's JSON text"))
		return
	}
	if value == "" {
		reply(w, r, nil, httpx.Invalid("value must not be empty"))
		return
	}
	var ifVersion *int64
	if !body.IsNull("if_version") {
		v, ok := body.Int("if_version", 0)
		if !ok {
			reply(w, r, nil, httpx.Invalid("if_version must be an integer >= 0"))
			return
		}
		ifVersion = &v
	}
	result, err := a.Router.Put(r.Context(), key, value, ifVersion)
	reply(w, r, result, err)
}

func (a *API) getData(w http.ResponseWriter, r *http.Request) {
	key, err := checkedKey(r)
	if err != nil {
		reply(w, r, nil, err)
		return
	}
	envelope, err := a.Router.Get(r.Context(), key)
	reply(w, r, envelope, err)
}

func (a *API) deleteData(w http.ResponseWriter, r *http.Request) {
	key, err := checkedKey(r)
	if err != nil {
		reply(w, r, nil, err)
		return
	}
	var ifVersion *int64
	if q := httpx.Query(r); q.Has("if_version") {
		v, ok := httpx.QueryInt(q.Get("if_version"))
		if !ok {
			reply(w, r, nil, httpx.Invalid("if_version must be an integer >= 0"))
			return
		}
		ifVersion = &v
	}
	result, err := a.Router.Delete(r.Context(), key, ifVersion)
	reply(w, r, result, err)
}

func (a *API) scanData(w http.ResponseWriter, r *http.Request) {
	q, err := scan.Parse(r)
	if err != nil {
		reply(w, r, nil, err)
		return
	}
	result, err := a.Router.Scan(r.Context(), q)
	reply(w, r, result, err)
}

// --- GET /cluster --------------------------------------------------------

type coordinatorView struct {
	Name  string `json:"name"`
	State string `json:"state"`
	Role  string `json:"role"`
}

// coordinators lists the group. One counts as UP if it answers soon, and is a
// member.
func (a *API) coordinators(r *http.Request) []coordinatorView {
	ctx, cancel := context.WithTimeout(r.Context(), 500*time.Millisecond)
	defer cancel()
	up := map[string]bool{a.Config.Self.Name: true}
	for _, status := range a.Group.askOthers(ctx) {
		up[status.Name] = status.Joined
	}
	views := []coordinatorView{}
	for _, peer := range a.Config.Peers {
		view := coordinatorView{Name: peer.Name, State: Down, Role: "follower"}
		if up[peer.Name] {
			view.State = Up
		}
		if peer.Name == a.Config.Self.Name {
			view.Role = "leader"
		}
		views = append(views, view)
	}
	return views
}

type nodeView struct {
	NodeID        string          `json:"node_id"`
	URL           string          `json:"url"`
	State         string          `json:"state"`
	Role          string          `json:"role"`
	LastHeartbeat string          `json:"last_heartbeat"`
	Keys          json.RawMessage `json:"keys"`
}

type shardView struct {
	Shard   int        `json:"shard"`
	Primary *string    `json:"primary"`
	InSync  []string   `json:"in_sync"`
	Nodes   []nodeView `json:"nodes"`
}

var null = json.RawMessage("null")

// keyCount asks a node for its live key count; null if it is DOWN or does not
// answer.
func (a *API) keyCount(r *http.Request, node NodeInfo) json.RawMessage {
	if node.State == Down {
		return null
	}
	stats, err := a.Nodes.call(r.Context(), http.MethodGet, node, "/internal/stats", nil, nil, NodeCallTimeout)
	if err != nil || stats.Status != http.StatusOK {
		return null
	}
	if keys, ok := stats.Body["keys"]; ok {
		return keys
	}
	return null
}

func (a *API) cluster(w http.ResponseWriter, r *http.Request) {
	shards := a.Registry.Snapshot()
	counts := map[string]json.RawMessage{}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, shard := range shards {
		for _, node := range shard.Nodes {
			wg.Add(1)
			go func() {
				defer wg.Done()
				keys := a.keyCount(r, node)
				mu.Lock()
				counts[node.NodeID] = keys
				mu.Unlock()
			}()
		}
	}
	wg.Wait()
	views := make([]shardView, 0, len(shards))
	for _, shard := range shards {
		view := shardView{Shard: shard.Shard, InSync: shard.InSync, Nodes: []nodeView{}}
		if shard.Primary != "" {
			primary := shard.Primary
			view.Primary = &primary
		}
		for _, node := range shard.Nodes {
			view.Nodes = append(view.Nodes, nodeView{
				NodeID: node.NodeID, URL: node.URL, State: node.State, Role: node.Role,
				LastHeartbeat: contract.FormatTime(node.LastHeartbeat), Keys: counts[node.NodeID],
			})
		}
		views = append(views, view)
	}
	reply(w, r, map[string]any{"generation": a.Nodes.Generation, "coordinators": a.coordinators(r), "shards": views}, nil)
}
