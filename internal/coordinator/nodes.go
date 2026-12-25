package coordinator

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"time"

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

type nodeReply struct {
	Status int
	Body   map[string]json.RawMessage
	Raw    []byte
}

// callNode makes one call to a storage node, forwarding the request id in ctx.
func callNode(ctx context.Context, client *http.Client, method, base, path string, query url.Values,
	body any, timeout time.Duration) (nodeReply, error) {
	target := base + path
	if len(query) > 0 {
		target += "?" + query.Encode()
	}
	reply, err := httpx.Call(ctx, client, method, target, nil, body, timeout)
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
	return nodeReply{Status: reply.Status, Body: obj, Raw: reply.Body}, nil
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
