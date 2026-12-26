package coordinator

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/pranavg18/emergency-resource-matching-v2/internal/contract"
	"github.com/pranavg18/emergency-resource-matching-v2/internal/httpx"
)

// NodeCallTimeout bounds every call to a storage node, so a node that hangs
// (rather than refusing connections) cannot hold up its caller, or the shard
// lock the caller may hold, for longer than that.
const NodeCallTimeout = 2 * time.Second

// SyncCallTimeout bounds POST /internal/sync/run.
const SyncCallTimeout = 30 * time.Second

// Unreachable means the node did not answer usefully: a network error, a
// timeout, a 5xx, or a reply that is not a JSON object. The caller decides
// whether that marks the node DOWN.
type Unreachable struct{ Reason string }

func (e *Unreachable) Error() string { return e.Reason }

// errReplaced means a storage node refused this coordinator because a newer
// one has called it. The node is healthy, so it must not be marked DOWN. If it
// refused before anything was changed, the caller gets errNotLeader instead, and
// the call is made again under the new leader.
var errReplaced = httpx.NewError(http.StatusServiceUnavailable, "STORAGE_UNAVAILABLE",
	"a newer coordinator has taken over from this one")

// Nodes calls the storage nodes in the name of one coordinator generation.
type Nodes struct {
	Client     *http.Client
	Generation int64 // sent with every call, so that nodes can refuse all but the newest
	// Replaced is called when a node knows a newer coordinator, perhaps many
	// times. It must not block. This coordinator can do no more harm by then,
	// but no good either, so it should stop leading. May be nil.
	Replaced func(reason string)
}

func (n *Nodes) replaced(reason string) {
	if n.Replaced != nil {
		n.Replaced(reason)
	}
}

type nodeReply struct {
	Status int
	Body   map[string]json.RawMessage
	Raw    []byte
}

// call makes one call to a storage node, forwarding the request id in ctx. Its
// error is errReplaced or an *Unreachable. A node that has another database than
// it registered with counts as unreachable: the one meant is gone.
func (n *Nodes) call(ctx context.Context, method string, node NodeInfo, path string, query url.Values,
	body any, timeout time.Duration) (nodeReply, error) {
	base := node.URL
	target := base + path
	if len(query) > 0 {
		target += "?" + query.Encode()
	}
	header := http.Header{}
	header.Set(contract.GenerationHeader, strconv.FormatInt(n.Generation, 10))
	if node.StoreID != "" {
		header.Set(contract.StoreHeader, node.StoreID)
		header.Set(contract.WritesHeader, strconv.FormatInt(node.Writes, 10))
	}
	reply, err := httpx.Call(ctx, n.Client, method, target, header, body, timeout)
	if err != nil {
		return nodeReply{}, &Unreachable{fmt.Sprintf("%s %s%s: %v", method, base, path, err)}
	}
	if reply.Status >= 500 {
		return nodeReply{}, &Unreachable{fmt.Sprintf("%s %s%s: HTTP %d", method, base, path, reply.Status)}
	}
	var obj map[string]json.RawMessage
	if json.Unmarshal(reply.Body, &obj) != nil || obj == nil {
		return nodeReply{}, &Unreachable{fmt.Sprintf("%s %s%s: reply is not a JSON object", method, base, path)}
	}
	result := nodeReply{Status: reply.Status, Body: obj, Raw: reply.Body}
	if reply.Status == http.StatusConflict {
		switch refusal := relay(result); refusal.Code {
		case "STALE_COORDINATOR":
			n.replaced(fmt.Sprintf("%s refused this coordinator: %s", base, refusal.Message))
			return nodeReply{}, errReplaced
		case "OTHER_STORE":
			return nodeReply{}, &Unreachable{fmt.Sprintf("%s %s%s: it came back with another database", method, base, path)}
		}
	}
	return result, nil
}

// relay passes a node's 4xx error through unchanged, extra fields included.
func relay(reply nodeReply) *httpx.Error {
	e := &httpx.Error{
		Status:  reply.Status,
		Code:    "INVALID_REQUEST",
		Message: fmt.Sprintf("storage node answered %d", reply.Status),
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(reply.Body["error"], &fields) != nil {
		return e
	}
	for name, raw := range fields {
		var text string
		switch {
		case name == "code" && json.Unmarshal(raw, &text) == nil:
			e.Code = text
		case name == "message" && json.Unmarshal(raw, &text) == nil:
			e.Message = text
		case name != "code" && name != "message":
			if e.Extra == nil {
				e.Extra = map[string]any{}
			}
			e.Extra[name] = raw
		}
	}
	return e
}
