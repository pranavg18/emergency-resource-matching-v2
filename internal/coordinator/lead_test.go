package coordinator

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"

	"github.com/pranavg18/emergency-resource-matching-v2/internal/httpx"
)

// newTestLead is a leader of three real Raft members. What the other two say
// about their term is up to status, which gets the leader's term.
func newTestLead(t *testing.T, status func(term uint64) Status) *Lead {
	t.Helper()
	names := []string{"a", "b", "c"}
	var servers []raft.Server
	var transports []*raft.InmemTransport
	for _, name := range names {
		address, transport := raft.NewInmemTransport("")
		servers = append(servers, raft.Server{ID: raft.ServerID(name + "/1"), Address: address})
		for _, other := range transports {
			other.Connect(transport.LocalAddr(), transport)
			transport.Connect(other.LocalAddr(), other)
		}
		transports = append(transports, transport)
	}
	var members []*raft.Raft
	for i := range names {
		cfg := raft.DefaultConfig()
		cfg.LocalID, cfg.Logger = servers[i].ID, hclog.NewNullLogger()
		// The leader steps down after a pause this long, and then the test fails.
		const patience = 400 * time.Millisecond
		cfg.HeartbeatTimeout, cfg.ElectionTimeout, cfg.LeaderLeaseTimeout = patience, patience, patience
		store := raft.NewInmemStore()
		snaps := raft.NewInmemSnapshotStore()
		if err := raft.BootstrapCluster(cfg, store, store, snaps, transports[i], raft.Configuration{Servers: servers}); err != nil {
			t.Fatal(err)
		}
		r, err := raft.NewRaft(cfg, &machine{}, store, store, snaps, transports[i])
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { r.Shutdown() })
		members = append(members, r)
	}
	leader := -1
	waitUntil(t, func() bool {
		for i, r := range members {
			if r.State() == raft.Leader {
				leader = i
			}
		}
		return leader >= 0
	})
	lead := &Lead{raft: members[leader], term: members[leader].CurrentTerm()}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(status(lead.term))
	}))
	t.Cleanup(server.Close)
	var peers []Peer
	for _, name := range names {
		peers = append(peers, Peer{Name: name, HTTP: strings.TrimPrefix(server.URL, "http://")})
	}
	lead.group = &Group{cfg: Config{Peers: peers, Self: peers[leader]}, id: servers[leader].ID, client: httpx.NewClient(), logger: quiet()}
	return lead
}

func TestConfirmAsksTheOthers(t *testing.T) {
	for name, test := range map[string]struct {
		status func(term uint64) Status
		want   error
	}{
		"same term":            {func(term uint64) Status { return Status{Joined: true, Term: term} }, nil},
		"one that is behind":   {func(term uint64) Status { return Status{Joined: true, Term: term - 1} }, nil},
		"a later election":     {func(term uint64) Status { return Status{Joined: true, Term: term + 1} }, errNotLeader},
		"emptied coordinators": {func(uint64) Status { return Status{} }, errNotLeader},
	} {
		t.Run(name, func(t *testing.T) {
			if err := newTestLead(t, test.status).Confirm(); !errors.Is(err, test.want) {
				t.Errorf("Confirm = %v, want %v", err, test.want)
			}
		})
	}
}

// One answer of two is enough. The other arrives later, on a connection that is
// used again.
func TestConfirmKeepsItsConnections(t *testing.T) {
	var asked atomic.Int64
	lead := newTestLead(t, func(term uint64) Status {
		if asked.Add(1)%2 == 0 {
			time.Sleep(2 * time.Millisecond)
		}
		return Status{Joined: true, Term: term}
	})
	var opened atomic.Int64
	dial := (&net.Dialer{}).DialContext
	lead.group.client.Transport.(*http.Transport).DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		opened.Add(1)
		return dial(ctx, network, address)
	}
	for range 100 {
		if err := lead.Confirm(); err != nil {
			t.Fatal(err)
		}
	}
	if n := opened.Load(); n > 20 {
		t.Errorf("%d connections for 100 confirmations", n)
	}
}

// A frozen coordinator still takes connections, but never answers.
func TestAFrozenCoordinatorIsNotAskedAgainAndAgain(t *testing.T) {
	lead := newTestLead(t, func(term uint64) Status { return Status{Joined: true, Term: term} })
	frozen, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer frozen.Close()
	for i, peer := range lead.group.cfg.Peers {
		if peer.Name != lead.group.cfg.Self.Name {
			lead.group.cfg.Peers[i].HTTP = frozen.Addr().String()
			break
		}
	}
	var opened atomic.Int64
	dial := (&net.Dialer{}).DialContext
	lead.group.client.Transport.(*http.Transport).DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		if address == frozen.Addr().String() {
			opened.Add(1)
		}
		return dial(ctx, network, address)
	}
	for range 1000 {
		if err := lead.Confirm(); err != nil {
			t.Fatal(err)
		}
	}
	if n := opened.Load(); n > 40 {
		t.Errorf("%d connections to it for 1000 confirmations", n)
	}
}

// Many reads share one round of questions, but never one that began before
// them: a new leader may have been elected since.
func TestAReadIsNotConfirmedByAnEarlierQuestion(t *testing.T) {
	var elected atomic.Bool
	asked, answer := make(chan struct{}, 4), make(chan struct{})
	lead := newTestLead(t, func(term uint64) Status {
		if elected.Load() {
			return Status{Joined: true, Term: term + 1}
		}
		asked <- struct{}{}
		<-answer
		return Status{Joined: true, Term: term}
	})
	early := make(chan error, 1)
	go func() { early <- lead.Confirm() }()
	<-asked
	<-asked // both have been asked for the first read
	elected.Store(true)
	late := make(chan error, 1)
	go func() { late <- lead.Confirm() }()
	time.Sleep(20 * time.Millisecond)
	close(answer)
	if err := <-early; err != nil {
		t.Errorf("the first read: %v", err)
	}
	if err := <-late; !errors.Is(err, errNotLeader) {
		t.Errorf("the second read: %v", err)
	}
}
