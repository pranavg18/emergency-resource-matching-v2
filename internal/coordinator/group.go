package coordinator

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
	"go.etcd.io/bbolt"

	"github.com/pranavg18/emergency-resource-matching-v2/internal/httpx"
)

const (
	raftFile    = "raft.db"
	raftTimeout = 2 * time.Second        // for a call between coordinators, and to hand Raft an entry
	joinEvery   = 100 * time.Millisecond // how often a new member asks to be let in
)

// Group is this coordinator's part in the group of coordinators. The group
// elects one leader, which does all the work, and keeps a copy of SavedState on
// every member's disk. It goes on as long as more than half of its members can
// reach each other.
//
// A coordinator whose disk is empty may not simply take part under its name. It
// has forgotten what it voted for and which changes it confirmed, so it could
// help elect a leader that lacks some of them. Raft would let it: a member with
// an empty log votes for anyone. Therefore every disk has an id of its own, and
// a new one stays silent until the group has listed it. The leader first
// removes the old disk, which the others must confirm, and then adds the new
// one, at first without a vote. A new group is started by one coordinator, and
// only if all of them are reachable and empty.
type Group struct {
	cfg        Config
	shardCount int
	logger     *slog.Logger
	client     *http.Client

	id     raft.ServerID // "name/disk"
	legacy *SavedState   // from before there were several coordinators
	store  *raftboltdb.BoltStore
	snaps  raft.SnapshotStore

	raft    atomic.Pointer[raft.Raft] // nil until this coordinator may take part
	joining sync.Mutex                // held by the leader while it changes the membership

	mu         sync.Mutex
	leader     Peer
	leaderGone context.Context // done once leader no longer leads
	forget     context.CancelFunc
}

// OpenGroup opens this coordinator's copy of the state. Run does the rest.
func OpenGroup(cfg Config, shardCount int, logger *slog.Logger) (*Group, error) {
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, err
	}
	g := &Group{cfg: cfg, shardCount: shardCount, logger: logger, client: httpx.NewClient(), forget: func() {}}
	var err error
	if g.legacy, err = loadLegacy(filepath.Join(cfg.DataDir, legacyStateFile), shardCount); err != nil {
		return nil, err
	}
	path := filepath.Join(cfg.DataDir, raftFile)
	g.store, err = raftboltdb.New(raftboltdb.Options{Path: path, BoltOptions: &bbolt.Options{Timeout: time.Second}})
	if errors.Is(err, bbolt.ErrTimeout) {
		return nil, fmt.Errorf("another coordinator is using %s", cfg.DataDir)
	}
	if err != nil {
		return nil, fmt.Errorf("opening %s: %w", path, err)
	}
	if g.snaps, err = raft.NewFileSnapshotStore(cfg.DataDir, 2, io.Discard); err != nil {
		return nil, errors.Join(err, g.store.Close())
	}
	if g.id, err = g.serverID(); err != nil {
		return nil, errors.Join(err, g.store.Close())
	}
	return g, nil
}

// serverID reads the id of this disk, and gives it one if it is new.
func (g *Group) serverID() (raft.ServerID, error) {
	key := []byte("server-id")
	raw, err := g.store.Get(key)
	if errors.Is(err, raftboltdb.ErrKeyNotFound) {
		raw = []byte(g.cfg.Self.Name + "/" + rand.Text()[:10])
		err = g.store.Set(key, raw)
	}
	if err != nil {
		return "", err
	}
	id := raft.ServerID(raw)
	if nameOf(id) != g.cfg.Self.Name {
		return "", fmt.Errorf("%s belongs to coordinator %s, not %s", g.cfg.DataDir, nameOf(id), g.cfg.Self.Name)
	}
	return id, nil
}

func nameOf(id raft.ServerID) string {
	name, _, _ := strings.Cut(string(id), "/")
	return name
}

func (g *Group) alone() bool { return len(g.cfg.Peers) == 1 }

func (g *Group) peer(name string) (Peer, bool) {
	i := slices.IndexFunc(g.cfg.Peers, func(p Peer) bool { return p.Name == name })
	if i < 0 {
		return Peer{}, false
	}
	return g.cfg.Peers[i], true
}

// Close ends this coordinator's part in the group.
func (g *Group) Close() error {
	var err error
	if r := g.raft.Load(); r != nil {
		err = r.Shutdown().Error()
	}
	return errors.Join(err, g.store.Close())
}

// Run takes part in the group until ctx is done. Whenever this coordinator
// becomes the leader it calls serve, which must not block and must stop its
// work when its context is done.
func (g *Group) Run(ctx context.Context, serve func(context.Context, *Lead)) error {
	founder, err := g.admission(ctx)
	if err != nil || ctx.Err() != nil {
		return err
	}
	r, err := g.start(founder)
	if err != nil {
		return err
	}
	g.raft.Store(r)
	go g.watch(ctx, r)
	go g.askForAVote(ctx, r)
	var end context.CancelFunc = func() {}
	defer func() { end() }()
	for {
		select {
		case <-ctx.Done():
			return nil
		case leads := <-r.LeaderCh():
			end()
			if !leads {
				g.logger.Warn("this coordinator no longer leads")
				continue
			}
			if lead := g.takeOver(ctx, r); lead != nil {
				leadCtx, cancel := context.WithCancel(ctx)
				end = cancel
				serve(leadCtx, lead)
			}
		}
	}
}

// admission waits until this coordinator may take part, and reports whether it
// is the one that starts the group.
func (g *Group) admission(ctx context.Context) (founder bool, err error) {
	known, err := raft.HasExistingState(g.store, g.store, g.snaps)
	if err != nil || known {
		return false, err
	}
	for waited := false; ctx.Err() == nil; waited = true {
		empty := []Status{g.Status()}
		for _, other := range g.askOthers(ctx) {
			switch {
			case !other.Joined:
				empty = append(empty, other)
			case slices.Contains(other.Members, string(g.id)):
				return false, nil
			default:
				g.askToJoin(ctx, other.Name)
			}
		}
		if len(empty) == len(g.cfg.Peers) && founderOf(empty) == g.cfg.Self.Name {
			return true, nil
		}
		if !waited {
			g.logger.Info(fmt.Sprintf("%s has a new disk and waits for the other coordinators", g.cfg.Self.Name))
		}
		pause(ctx, joinEvery)
	}
	return false, nil
}

// founderOf picks who starts a new group: the coordinator with the newest state
// from before there were several, and among equals the first by name.
func founderOf(empty []Status) string {
	return slices.MinFunc(empty, func(a, b Status) int {
		if a.Legacy != b.Legacy {
			return int(max(-1, min(1, b.Legacy-a.Legacy)))
		}
		return strings.Compare(a.Name, b.Name)
	}).Name
}

func pause(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

// start runs Raft. A founder begins as a group of one; the others then join it.
func (g *Group) start(founder bool) (*raft.Raft, error) {
	cfg := raft.DefaultConfig()
	cfg.LocalID = g.id
	cfg.Logger = raftLogger(g.logger)
	cfg.SnapshotThreshold, cfg.TrailingLogs = 1000, 1000
	timeout := g.cfg.ElectionTimeout
	var transport raft.Transport
	var address raft.ServerAddress
	if g.alone() {
		timeout = 50 * time.Millisecond // there is nobody to wait for
		address, transport = raft.NewInmemTransport("alone")
	} else {
		address = raft.ServerAddress(g.cfg.Self.Raft)
		_, port, err := net.SplitHostPort(g.cfg.Self.Raft)
		if err != nil {
			return nil, err
		}
		listener, err := net.Listen("tcp", ":"+port)
		if err != nil {
			return nil, err
		}
		transport = raft.NewNetworkTransportWithConfig(&raft.NetworkTransportConfig{
			Stream: stream{listener, address}, MaxPool: 3, Timeout: raftTimeout, Logger: cfg.Logger})
	}
	cfg.HeartbeatTimeout, cfg.ElectionTimeout, cfg.LeaderLeaseTimeout = timeout, timeout, timeout/2
	if founder {
		only := raft.Configuration{Servers: []raft.Server{{ID: g.id, Address: address}}}
		if err := raft.BootstrapCluster(cfg, g.store, g.store, g.snaps, transport, only); err != nil {
			return nil, err
		}
		g.logger.Info(fmt.Sprintf("%s starts a new group of coordinators", g.cfg.Self.Name))
	}
	return raft.NewRaft(cfg, &machine{state: SavedState{InSync: make([][]string, g.shardCount)}}, g.store, g.store, g.snaps, transport)
}

// stream lets coordinators find each other by host name: a pod keeps its name
// but not its address.
type stream struct {
	net.Listener
	address raft.ServerAddress
}

func (s stream) Addr() net.Addr  { return s }
func (s stream) Network() string { return "tcp" }
func (s stream) String() string  { return string(s.address) }

func (s stream) Dial(address raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	return net.DialTimeout("tcp", string(address), timeout)
}

// raftLogger passes the library's messages on at DEBUG. It reports every retry
// as an error; what matters is logged here in Group.
func raftLogger(logger *slog.Logger) hclog.Logger {
	return hclog.New(&hclog.LoggerOptions{Name: "raft", Level: hclog.Debug, DisableTime: true, Output: debugWriter{logger}})
}

type debugWriter struct{ logger *slog.Logger }

func (w debugWriter) Write(line []byte) (int, error) {
	w.logger.Debug(strings.TrimSpace(string(line)))
	return len(line), nil
}

// watch keeps track of who leads.
func (g *Group) watch(ctx context.Context, r *raft.Raft) {
	changes := make(chan raft.Observation, 16)
	r.RegisterObserver(raft.NewObserver(changes, false, func(o *raft.Observation) bool {
		_, ok := o.Data.(raft.LeaderObservation)
		return ok
	}))
	for {
		_, id := r.LeaderWithID() // not from the event: if one was dropped, more are waiting
		g.setLeader(nameOf(id))
		select {
		case <-ctx.Done():
			return
		case <-changes:
		}
	}
}

func (g *Group) setLeader(name string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if name == g.leader.Name {
		return
	}
	g.forget()
	g.leader, g.leaderGone, g.forget = Peer{}, nil, func() {}
	if peer, ok := g.peer(name); ok {
		g.leader = peer
		g.leaderGone, g.forget = context.WithCancel(context.Background())
		g.logger.Info(fmt.Sprintf("%s leads the coordinators", name))
	}
}

// Leader is the coordinator that leads as far as this one knows. gone is done
// once that has changed.
func (g *Group) Leader() (peer Peer, gone context.Context, ok bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.leader, g.leaderGone, g.leaderGone != nil
}

// InTouch reports whether this coordinator can serve callers: it knows a
// leader, and has heard from it lately.
func (g *Group) InTouch() bool {
	leader, _, ok := g.Leader()
	r := g.raft.Load()
	return ok && (leader.Name == g.cfg.Self.Name || time.Since(r.LastContact()) < 2*g.cfg.ElectionTimeout)
}

// --- What the coordinators ask each other, over HTTP ---------------------

// Status is the reply to GET /internal/coordinators/status.
type Status struct {
	Name    string   `json:"name"`
	Term    uint64   `json:"term"`    // the latest election it knows of
	Joined  bool     `json:"joined"`  // it takes part in a group
	Members []string `json:"members"` // server ids, as far as it knows
	// Legacy is the generation of its state from before there were several
	// coordinators: 0 if that is older than generations, -1 if it has none.
	Legacy int64 `json:"legacy"`
}

// Status describes this coordinator.
func (g *Group) Status() Status {
	status := Status{Name: g.cfg.Self.Name, Members: []string{}, Legacy: -1}
	if g.legacy != nil {
		status.Legacy = g.legacy.Generation
	}
	if r := g.raft.Load(); r != nil {
		status.Joined, status.Term = true, r.CurrentTerm()
		for _, server := range r.GetConfiguration().Configuration().Servers {
			status.Members = append(status.Members, string(server.ID))
		}
	}
	return status
}

const statusPath, joinPath = "/internal/coordinators/status", "/internal/coordinators/join"

func (g *Group) ask(ctx context.Context, peer Peer) (Status, error) {
	reply, err := httpx.Call(ctx, g.client, http.MethodGet, "http://"+peer.HTTP+statusPath, nil, nil, raftTimeout)
	var status Status
	if err == nil && reply.Status != http.StatusOK {
		err = fmt.Errorf("status %d", reply.Status)
	}
	if err == nil {
		err = json.Unmarshal(reply.Body, &status)
	}
	return status, err
}

// askOthers returns the status of every other coordinator that answers.
func (g *Group) askOthers(ctx context.Context) []Status {
	answers := make([]*Status, len(g.cfg.Peers))
	var wg sync.WaitGroup
	for i, peer := range g.cfg.Peers {
		if peer.Name == g.cfg.Self.Name {
			continue
		}
		wg.Go(func() {
			if status, err := g.ask(ctx, peer); err == nil && status.Name == peer.Name {
				answers[i] = &status
			}
		})
	}
	wg.Wait()
	var out []Status
	for _, status := range answers {
		if status != nil {
			out = append(out, *status)
		}
	}
	return out
}

// askToJoin asks the group, through one of its members, to take this one in.
// It is repeated until it worked, so failures need no answer.
func (g *Group) askToJoin(ctx context.Context, through string) {
	peer, _ := g.peer(through)
	body := map[string]string{"id": string(g.id)}
	if _, err := httpx.Call(ctx, g.client, http.MethodPost, "http://"+peer.HTTP+joinPath, nil, body, 2*raftTimeout); err != nil {
		g.logger.Debug(fmt.Sprintf("asking %s to join: %v", through, err))
	}
}

// askForAVote makes a new member a full one. It is listed without a vote first,
// so that the group does not depend on it before it runs.
func (g *Group) askForAVote(ctx context.Context, r *raft.Raft) {
	for ; ctx.Err() == nil; pause(ctx, joinEvery) {
		for _, server := range r.GetConfiguration().Configuration().Servers {
			if server.ID == g.id && server.Suffrage == raft.Voter {
				return
			}
		}
		if leader, _, ok := g.Leader(); ok {
			g.askToJoin(ctx, leader.Name)
		}
	}
}

var errBusy = httpx.NewError(http.StatusServiceUnavailable, "STORAGE_UNAVAILABLE", "another coordinator is joining; try again")

// Join takes a coordinator into the group, one step per call: remove the disk
// it had before, list the new one, give it a vote. Only the leader can do this.
func (g *Group) Join(id raft.ServerID) error {
	peer, ok := g.peer(nameOf(id))
	r := g.raft.Load()
	if !ok || g.alone() || nameOf(id) == g.cfg.Self.Name {
		return httpx.Invalid("%s is not another coordinator of this group", id)
	}
	if !g.joining.TryLock() {
		return errBusy
	}
	defer g.joining.Unlock()
	listed := false
	for _, server := range r.GetConfiguration().Configuration().Servers {
		switch {
		case server.ID == id && server.Suffrage == raft.Voter:
			return nil
		case server.ID == id:
			listed = true
		case nameOf(server.ID) == peer.Name:
			// Confirmed by the others before the new disk is listed. From then on
			// none of them asks this address for a vote on the old one's behalf.
			if err := r.RemoveServer(server.ID, 0, raftTimeout).Error(); err != nil {
				return err
			}
			g.logger.Warn(fmt.Sprintf("%s came back with a new disk: its old one is no longer a member", peer.Name))
		}
	}
	if !listed {
		return r.AddNonvoter(id, raft.ServerAddress(peer.Raft), 0, raftTimeout).Error()
	}
	if err := r.AddVoter(id, raft.ServerAddress(peer.Raft), 0, raftTimeout).Error(); err != nil {
		return err
	}
	g.logger.Info(fmt.Sprintf("%s has joined the coordinators", peer.Name))
	return nil
}

// HandOver passes the lead on, which is much faster than leaving the others to
// notice that this coordinator has stopped.
func (g *Group) HandOver() {
	if r := g.raft.Load(); r != nil && !g.alone() && r.State() == raft.Leader {
		if err := r.LeadershipTransfer().Error(); err != nil {
			g.logger.Warn(fmt.Sprintf("could not hand over the lead: %v", err))
		}
	}
}
