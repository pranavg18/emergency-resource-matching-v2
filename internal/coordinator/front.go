package coordinator

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/pranavg18/emergency-resource-matching-v2/internal/httpx"
)

const (
	// patience is how long a call waits for a leader, during an election. The
	// services wait longer for an answer (common/config.py).
	patience = 3 * time.Second
	// answerTimeout bounds a call passed on to the leader. A write may have to
	// wait there for a sync pass to finish.
	answerTimeout = SyncCallTimeout + 5*time.Second
	// lateAnswers is how much longer a call waits for its answer once another
	// coordinator leads. One that handed over has finished its calls, so the
	// answer is on its way; one that is frozen or gone will not give any.
	lateAnswers = time.Second

	forwardedHeader = "X-Coordinator-Forwarded"
)

// Front is what callers see of a coordinator. They may call any of them: the
// leader does the work, and the others pass calls on to it. During an election
// a call waits instead of failing, as long as that is safe.
type Front struct {
	Metrics http.HandlerFunc // serves GET /metrics

	cfg     Config
	group   *Group
	client  *http.Client
	timings *Metrics
	logger  *slog.Logger
	retire  func(error)
	leading atomic.Pointer[API] // nil while another coordinator leads
	running atomic.Int64        // calls this coordinator is answering as the leader
	closing atomic.Bool         // it takes no more of them
}

// NewFront returns the front of group. Its Serve method belongs in Group.Run.
// retire is called with the reason if this process must stop.
func NewFront(cfg Config, group *Group, timings *Metrics, logger *slog.Logger, retire func(error)) *Front {
	return &Front{cfg: cfg, group: group, client: httpx.NewClient(), timings: timings, logger: logger, retire: retire}
}

// Serve starts leading: it answers calls itself until ctx is done.
func (f *Front) Serve(ctx context.Context, lead *Lead) {
	ctx, end := context.WithCancel(ctx)
	var api *API
	api = lead.start(ctx, f.cfg, f.timings, f.logger, func(reason string) {
		end()
		if f.leading.CompareAndSwap(api, nil) {
			go f.challenged(lead, reason)
		}
	})
	f.leading.Store(api)
	context.AfterFunc(ctx, func() { f.leading.CompareAndSwap(api, nil) })
}

// challenged looks into a storage node's claim that a newer coordinator leads.
// Usually that is true, and Raft is about to say the same. If this one still
// leads its group, there must be another group using the same storage nodes,
// and only a person can tell which of them is right.
func (f *Front) challenged(lead *Lead, reason string) {
	if lead.Confirm() == nil {
		f.retire(fmt.Errorf("replaced by a newer coordinator outside this group: %s", reason))
		return
	}
	f.logger.Warn("stopped leading: " + reason)
}

// HandOver lets another coordinator lead before this one stops. It first
// finishes the calls it has begun: one that is cut off halfway fails, because
// nobody can tell what became of it. New ones wait for the next leader.
func (f *Front) HandOver() {
	f.closing.Store(true)
	for deadline := time.Now().Add(patience / 2); f.running.Load() > 0 && time.Now().Before(deadline); {
		time.Sleep(2 * time.Millisecond)
	}
	f.group.HandOver()
}

// lead runs handle if this coordinator leads, and returns nil if it does not.
func (f *Front) lead(r *http.Request, handle func(*API, http.ResponseWriter, *http.Request)) *answer {
	f.running.Add(1) // before looking at closing, so that HandOver misses no call
	defer f.running.Add(-1)
	api := f.leading.Load()
	if api == nil || f.closing.Load() {
		return nil
	}
	a := &answer{header: http.Header{}, status: http.StatusOK}
	handle(api, a, r)
	return a
}

// Describe and Collect export what the leader knows about the storage nodes,
// and who leads. Only the leader exports the former, so no value is outdated.
func (f *Front) Describe(ch chan<- *prometheus.Desc) {
	(*Registry)(nil).Describe(ch)
	ch <- leaderDesc
}

func (f *Front) Collect(ch chan<- prometheus.Metric) {
	api := f.leading.Load()
	if api != nil {
		api.Registry.Collect(ch)
	}
	ch <- prometheus.MustNewConstMetric(leaderDesc, prometheus.GaugeValue, float64(oneIf(api != nil)), f.cfg.Self.Name)
}

// Routes returns the coordinator's router. Wrap it with httpx.Wrap.
func (f *Front) Routes() *httpx.Router {
	rt := &httpx.Router{}
	rt.Handle("GET", "/healthz", func(w http.ResponseWriter, r *http.Request) {
		reply(w, r, map[string]string{"status": "ok"}, nil)
	})
	rt.Handle("GET", "/readyz", f.readyz)
	rt.Handle("GET", "/metrics", f.Metrics)
	rt.Handle("GET", statusPath, func(w http.ResponseWriter, r *http.Request) { reply(w, r, f.group.Status(), nil) })
	for _, route := range leaderRoutes {
		rt.Handle(route.method, route.pattern, func(w http.ResponseWriter, r *http.Request) { f.serve(w, r, route.handle) })
	}
	return rt
}

// readyz: ready while calls can reach a leader through this coordinator.
func (f *Front) readyz(w http.ResponseWriter, r *http.Request) {
	if f.closing.Load() || !f.group.InTouch() {
		httpx.WriteJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "not_ready", "reason": "no leader, or stopping"})
		return
	}
	reply(w, r, map[string]string{"status": "ready"}, nil)
}

// answer is a complete response, kept until it is clear that it counts.
type answer struct {
	header http.Header
	status int
	body   bytes.Buffer
}

func (a *answer) Header() http.Header         { return a.header }
func (a *answer) WriteHeader(status int)      { a.status = status }
func (a *answer) Write(b []byte) (int, error) { return a.body.Write(b) }

// notLeader reports whether the coordinator asked did not lead, and so did
// nothing at all.
func (a *answer) notLeader() bool {
	var body struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	return a.status == http.StatusServiceUnavailable && json.Unmarshal(a.body.Bytes(), &body) == nil &&
		body.Error.Code == errNotLeader.Code
}

func (a *answer) send(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(a.body.Len()))
	w.WriteHeader(a.status)
	_, _ = w.Write(a.body.Bytes())
}

// serve answers a call through whoever leads. It tries again only if the last
// attempt did nothing, or could do no harm.
func (f *Front) serve(w http.ResponseWriter, r *http.Request, handle func(*API, http.ResponseWriter, *http.Request)) {
	body, err := io.ReadAll(io.LimitReader(r.Body, httpx.MaxBodyBytes+1))
	if err != nil {
		reply(w, r, nil, httpx.Invalid("could not read the body"))
		return
	}
	giveUp := time.Now().Add(patience)
	for {
		r.Body = io.NopCloser(bytes.NewReader(body))
		if a := f.lead(r, handle); a != nil {
			if !a.notLeader() {
				a.send(w)
				return
			}
		} else if r.Header.Get(forwardedHeader) != "" {
			reply(w, r, nil, errNotLeader) // whoever sent it here looks again
			return
		} else if leader, gone, ok := f.group.Leader(); ok && leader.Name != f.cfg.Self.Name {
			a, err := f.pass(r, body, leader, gone)
			if err == nil && !a.notLeader() {
				a.send(w)
				return
			}
			if err != nil && !harmless(r, err) {
				httpx.Logger(r.Context()).Warn(fmt.Sprintf("%s did not answer: %v", leader.Name, err))
				reply(w, r, nil, httpx.NewError(http.StatusServiceUnavailable, "STORAGE_UNAVAILABLE",
					"the leading coordinator did not answer; the call may have been carried out"))
				return
			}
		}
		if time.Now().After(giveUp) {
			reply(w, r, nil, httpx.NewError(http.StatusServiceUnavailable, "STORAGE_UNAVAILABLE", "no coordinator leads at the moment"))
			return
		}
		pause(r.Context(), 20*time.Millisecond)
	}
}

// harmless reports whether a failed call can be made again: it only reads, or
// it never reached the leader.
func harmless(r *http.Request, err error) bool {
	var op *net.OpError
	return r.Method == http.MethodGet || r.Method == http.MethodHead || errors.As(err, &op) && op.Op == "dial"
}

// pass sends a call on to the leader and stops waiting once that one no longer
// leads: a frozen leader would not answer for a long time.
func (f *Front) pass(r *http.Request, body []byte, leader Peer, gone context.Context) (*answer, error) {
	ctx, cancel := context.WithTimeout(r.Context(), answerTimeout)
	defer cancel()
	defer context.AfterFunc(gone, func() { pause(ctx, lateAnswers); cancel() })()
	req, err := http.NewRequestWithContext(ctx, r.Method, "http://"+leader.HTTP+r.URL.RequestURI(), bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set(httpx.RequestIDHeader, httpx.RequestID(r.Context()))
	req.Header.Set(forwardedHeader, f.cfg.Self.Name)
	resp, err := f.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	a := &answer{status: resp.StatusCode}
	_, err = a.body.ReadFrom(resp.Body)
	return a, err
}
