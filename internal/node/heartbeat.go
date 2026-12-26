package node

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/pranavg18/emergency-resource-matching-v2/internal/httpx"
	"github.com/pranavg18/emergency-resource-matching-v2/internal/store"
)

const (
	callTimeout     = 2 * time.Second
	firstBackoff    = 500 * time.Millisecond
	maxBackoff      = 5 * time.Second
	defaultInterval = 2 * time.Second
)

// Heartbeat registers this node with the coordinator and then heartbeats.
//
//   - Registration is retried with backoff until the coordinator answers, so a
//     node may start before the coordinator.
//   - The interval comes from the registration reply, so it is set in one
//     place, the coordinator.
//   - A heartbeat answered with 404 means that the coordinator does not know
//     this node, because it has restarted or only just leads: register again.
//   - A coordinator takes a node only once the node refuses all earlier ones.
//     It answers the first registration with its generation; the node saves
//     that and registers again.
//   - It also says if this database must have counted more changes than it has.
//     Then the disk is an older copy; it gets a new id and registers with that.
//   - Any other failure is logged once and retried; the node keeps serving.
type Heartbeat struct {
	Config Config
	Client *http.Client
	Gate   *Gate
	Store  *store.Store
	Logger *slog.Logger

	again      chan struct{} // see Again
	registered bool
	interval   time.Duration
	view       string // "state role" as the coordinator last reported it
	failing    bool
}

// Again makes Run register again at once: another coordinator leads now, and
// does not know this node yet.
func (h *Heartbeat) Again() {
	select {
	case h.again <- struct{}{}:
	default: // it is about to
	}
}

// NewHeartbeat returns a loop that has not started yet.
func NewHeartbeat(cfg Config, client *http.Client, gate *Gate, st *store.Store, logger *slog.Logger) *Heartbeat {
	return &Heartbeat{Config: cfg, Client: client, Gate: gate, Store: st, Logger: logger,
		again: make(chan struct{}, 1)}
}

// Run loops until ctx is done.
func (h *Heartbeat) Run(ctx context.Context) {
	h.interval = defaultInterval
	backoff := firstBackoff
	for ctx.Err() == nil {
		if !h.registered {
			if h.register(ctx) {
				backoff = firstBackoff
				continue
			}
			h.sleep(ctx, backoff)
			backoff = min(backoff*2, maxBackoff)
			continue
		}
		if h.sleep(ctx, h.interval) {
			h.registered = false
			continue
		}
		h.heartbeat(ctx)
	}
}

// sleep waits for d, ctx or Again, and reports whether it was the last.
func (h *Heartbeat) sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	case <-h.again:
		return true
	}
	return false
}

type view struct {
	State               string `json:"state"`
	Role                string `json:"role"`
	HeartbeatIntervalMS *int64 `json:"heartbeat_interval_ms"`
}

func (h *Heartbeat) post(ctx context.Context, path string, body any) (httpx.Reply, error) {
	return httpx.Call(ctx, h.Client, http.MethodPost, h.Config.CoordinatorURL+path, nil, body, callTimeout)
}

func (h *Heartbeat) register(ctx context.Context) bool {
	// Not registering beats claiming 0: the coordinator would take this node
	// for an empty one.
	stats, err := h.Store.Stats()
	if err != nil {
		h.failed(fmt.Sprintf("cannot register: reading the store failed: %v", err))
		return false
	}
	body := map[string]any{
		"node_id":     h.Config.NodeID,
		"shard":       h.Config.Shard,
		"url":         h.Config.NodeURL,
		"max_version": stats.MaxVersion,
	}
	var reply httpx.Reply
	for again, tries := true, 0; again && tries < 4; tries++ {
		id := h.Store.ID()
		body["generation"], body["store_id"], body["writes"] = h.Gate.Current(), id, h.Store.Writes()
		if reply, err = h.post(ctx, "/internal/nodes/register", body); err == nil {
			again, err = h.comply(reply, id)
		}
		if err != nil {
			h.failed(fmt.Sprintf("cannot register with coordinator: %v", err))
			return false
		}
	}
	if reply.Status != http.StatusOK {
		h.failed(fmt.Sprintf("registration rejected with %d: %.200s", reply.Status, reply.Body))
		return false
	}
	var v view
	if json.Unmarshal(reply.Body, &v) != nil {
		h.failed("cannot register with coordinator: reply is not JSON")
		return false
	}
	h.registered = true
	if v.HeartbeatIntervalMS != nil && *v.HeartbeatIntervalMS > 0 {
		h.interval = time.Duration(*v.HeartbeatIntervalMS) * time.Millisecond
	}
	h.recovered()
	h.updateView(v, "registered")
	return true
}

// comply does what the coordinator asks for before it takes a node, and
// returns whether to register again.
func (h *Heartbeat) comply(reply httpx.Reply, storeID string) (again bool, err error) {
	var body struct {
		Error struct {
			Code       string `json:"code"`
			Generation int64  `json:"generation"`
			Writes     int64  `json:"writes"`
		} `json:"error"`
	}
	if reply.Status != http.StatusConflict || json.Unmarshal(reply.Body, &body) != nil {
		return false, nil
	}
	switch body.Error.Code {
	case "NEW_GENERATION":
		return true, h.Gate.Admit(body.Error.Generation)
	case "OLDER_COPY":
		_, err := renewOlderCopy(h.Store, storeID, body.Error.Writes, h.Logger)
		return true, err
	}
	return false, nil
}

func (h *Heartbeat) heartbeat(ctx context.Context) {
	reply, err := h.post(ctx, "/internal/nodes/heartbeat",
		map[string]any{"node_id": h.Config.NodeID, "store_id": h.Store.ID(), "writes": h.Store.Writes()})
	if err != nil {
		h.failed(fmt.Sprintf("heartbeat failed: %v", err))
		return
	}
	if reply.Status == http.StatusNotFound {
		h.Logger.Warn("the coordinator does not know this node (it restarted, or another one leads); registering again")
		h.registered = false
		return
	}
	if reply.Status != http.StatusOK {
		h.failed(fmt.Sprintf("heartbeat rejected with %d: %.200s", reply.Status, reply.Body))
		return
	}
	var v view
	if json.Unmarshal(reply.Body, &v) != nil {
		h.failed("heartbeat failed: reply is not JSON")
		return
	}
	h.recovered()
	h.updateView(v, "now")
}

func (h *Heartbeat) updateView(v view, verb string) {
	if current := v.State + " " + v.Role; current != h.view {
		h.Logger.Info(fmt.Sprintf("%s as %s %s", verb, v.State, v.Role))
		h.view = current
	}
}

// failed logs the first failure in a run at WARNING and the rest at DEBUG.
func (h *Heartbeat) failed(message string) {
	if h.failing {
		h.Logger.Debug(message)
	} else {
		h.Logger.Warn(message)
	}
	h.failing = true
}

func (h *Heartbeat) recovered() {
	if h.failing {
		h.Logger.Info("coordinator reachable again")
	}
	h.failing = false
}
